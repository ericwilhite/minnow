/** Bounded best-group ids; aggregate state stays put until only the winners are emitted. */
import type { Rel } from "../../ir/ir.js";
import { OBJECT_OVERHEAD_BYTES } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import { BATCH_ROWS } from "../../vector/vector.js";
import type { FlatVector } from "../../vector/vector.js";
import type { ByteCharge } from "../../vector/varlen.js";
import { isByteCollation, type SortColumn } from "../sort-keys.js";
import { Charged } from "./groups.js";

export interface GroupTopNSpec {
  /** LIMIT + OFFSET. The downstream sorter still applies the actual offset and order. */
  readonly count: number;
  readonly keys: readonly SortColumn[];
}

/** Direct read-only view of a group key or aggregate accumulator for zero-allocation ranking. */
export type RankColumn =
  | { readonly kind: "i32"; readonly values: Int32Array; readonly nullId: number }
  | { readonly kind: "count"; readonly values: Float64Array }
  | { readonly kind: "f64"; readonly values: Float64Array; readonly has: Uint8Array }
  | {
      readonly kind: "bytes";
      readonly compare: (a: number, b: number) => number;
      readonly nullId: number;
    };

function isSupportedGroupKey(type: PhysicalType | undefined): boolean {
  return (
    type?.kind === "int32" ||
    type?.kind === "text" ||
    type?.kind === "bytes" ||
    type?.kind === "uuid"
  );
}

/** Finalizers must be copy-only: omitting a losing group's fallible cast could hide an error. */
export function supportsGroupTopN(
  rel: Extract<Rel, { op: "aggregate" }>,
  input: readonly PhysicalType[],
  top: GroupTopNSpec,
): boolean {
  const keyType = input[rel.groupBy[0] ?? -1];
  return (
    top.count > 0 &&
    top.count <= BATCH_ROWS &&
    Number.isSafeInteger(top.count) &&
    rel.groupBy.length === 1 &&
    isSupportedGroupKey(keyType) &&
    rel.aggregates.every(
      (a) =>
        a.fn === "count" ||
        a.fn === "count_star" ||
        (a.fn === "sum" && a.type.kind === "float64" && a.args[0]?.type.kind === "float64"),
    ) &&
    top.keys.length > 0 &&
    top.keys.length <= 4 &&
    top.keys.some((k) => k.column === 0) &&
    top.keys.every((k) => {
      if (k.column === 0) return keyType?.kind === "int32" || isByteCollation(k.collation);
      const agg = rel.aggregates[k.column - 1];
      return (
        agg?.fn === "count" ||
        agg?.fn === "count_star" ||
        (agg?.fn === "sum" && agg.type.kind === "float64" && agg.args[0]?.type.kind === "float64")
      );
    })
  );
}

/** Direct projections preserve ranking. HAVING, computed projections and other consumers stop it. */
export function groupTopNShape(
  sort: Extract<Rel, { op: "sort" }>,
): { aggregate: Extract<Rel, { op: "aggregate" }>; spec: GroupTopNSpec } | null {
  if (
    sort.withTies ||
    sort.limit?.kind !== "const" ||
    (sort.offset !== null && sort.offset.kind !== "const")
  )
    return null;
  const offset = sort.offset?.value ?? 0,
    count = sort.limit.value + offset;
  if (
    !Number.isSafeInteger(offset) ||
    offset < 0 ||
    sort.limit.value < 1 ||
    !Number.isSafeInteger(count)
  )
    return null;
  let aggregate = sort.input;
  let indexes = aggregate.output.map((_, i) => i);
  while (aggregate.op === "project") {
    const project = aggregate;
    if (project.exprs.some((e) => e.op !== "column")) return null;
    indexes = indexes.map((i) => {
      const e = project.exprs[i];
      return e?.op === "column" ? e.index : -1;
    });
    if (indexes.some((i) => i < 0)) return null;
    aggregate = project.input;
  }
  if (aggregate.op !== "aggregate") return null;
  const keys: SortColumn[] = [];
  for (const key of sort.keys) {
    if (key.expr.op !== "column") return null;
    const column = indexes[key.expr.index];
    if (column === undefined) return null;
    keys.push({ column, direction: key.direction, nulls: key.nulls, collation: key.collation });
  }
  const spec = { count, keys };
  return supportsGroupTopN(
    aggregate,
    aggregate.input.output.map((c) => c.type),
    spec,
  )
    ? { aggregate, spec }
    : null;
}

export class GroupTopN {
  readonly #memory: Charged;
  readonly #ids: Int32Array;
  readonly #values: Float64Array;
  #size = 0;
  constructor(
    readonly spec: GroupTopNSpec,
    charge: ByteCharge,
  ) {
    if (
      !Number.isSafeInteger(spec.count) ||
      spec.count < 1 ||
      spec.count > BATCH_ROWS ||
      spec.keys.length < 1 ||
      spec.keys.length > 4
    )
      throw new RangeError("Invalid group top-N bounds");
    this.#memory = new Charged(charge);
    try {
      // Heap, charge tracker and the two typed-array views.
      this.#memory.take(4 * OBJECT_OVERHEAD_BYTES);
      this.#ids = this.#memory.make(Int32Array, spec.count);
      this.#values = this.#memory.make(Float64Array, spec.count * spec.keys.length);
    } catch (error) {
      this.#memory.close();
      throw error;
    }
  }
  get size(): number {
    return this.#size;
  }
  group(index: number): number {
    return this.#ids[index] ?? 0;
  }
  /** Only int32 group keys and safe COUNT results enter here; NaN represents their NULL. */
  #value(column: FlatVector, row: number): number {
    if (column.validity !== null && ((column.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0)
      return NaN;
    const data = column.data;
    if (data.layout === "i32") return data.values[row] ?? 0;
    if (data.layout === "int64" && data.values.repr === "safe") return data.values.values[row] ?? 0;
    throw new TypeError("group top-N requires integer group keys or safe COUNT results");
  }
  #compare(a: number, b: number, key: SortColumn): number {
    const an = Number.isNaN(a),
      bn = Number.isNaN(b);
    if (an || bn) return an === bn ? 0 : an === (key.nulls === "first") ? -1 : 1;
    const order = a < b ? -1 : a > b ? 1 : 0;
    return key.direction === "asc" ? order : -order;
  }
  #slots(a: number, b: number): number {
    const { count, keys } = this.spec;
    for (let k = 0; k < keys.length; k++) {
      const key = keys[k];
      if (!key) throw new Error("group top-N key");
      const c = this.#compare(
        this.#values[k * count + a] ?? 0,
        this.#values[k * count + b] ?? 0,
        key,
      );
      if (c) return c;
    }
    return (this.#ids[a] ?? 0) - (this.#ids[b] ?? 0);
  }
  #swap(a: number, b: number): void {
    const id = this.#ids[a] ?? 0;
    this.#ids[a] = this.#ids[b] ?? 0;
    this.#ids[b] = id;
    for (let k = 0; k < this.spec.keys.length; k++) {
      const x = k * this.spec.count + a,
        y = k * this.spec.count + b,
        value = this.#values[x] ?? 0;
      this.#values[x] = this.#values[y] ?? 0;
      this.#values[y] = value;
    }
  }
  #repair(slot: number): void {
    if (slot !== 0) {
      while (slot > 0) {
        const parent = (slot - 1) >>> 1;
        if (this.#slots(slot, parent) <= 0) break;
        this.#swap(slot, parent);
        slot = parent;
      }
    } else
      for (;;) {
        const left = slot * 2 + 1;
        if (left >= this.#size) break;
        const right = left + 1,
          worst = right < this.#size && this.#slots(right, left) > 0 ? right : left;
        if (this.#slots(worst, slot) <= 0) break;
        this.#swap(slot, worst);
        slot = worst;
      }
  }
  /** Dense two-key batches avoid a type/validity check for every group and every comparison. */
  #dense(columns: readonly FlatVector[], first: number, length: number): boolean {
    if (
      this.spec.keys.length !== 2 ||
      columns.length !== 2 ||
      columns[0]?.validity !== null ||
      columns[1]?.validity !== null
    )
      return false;
    const a = columns[0].data,
      b = columns[1].data;
    const left =
      a.layout === "i32"
        ? a.values
        : a.layout === "int64" && a.values.repr === "safe"
          ? a.values.values
          : null;
    const right =
      b.layout === "i32"
        ? b.values
        : b.layout === "int64" && b.values.repr === "safe"
          ? b.values.values
          : null;
    const { count, keys } = this.spec;
    if (!left || !right || Number.isNaN(this.#values[0]) || Number.isNaN(this.#values[count]))
      return false;
    const ad = keys[0]?.direction === "asc" ? 1 : -1,
      bd = keys[1]?.direction === "asc" ? 1 : -1;
    for (let row = 0; row < length; row++) {
      const id = first + row,
        x = left[row] ?? 0,
        y = right[row] ?? 0;
      if (this.#size === count) {
        const primary = ad * (x - (this.#values[0] ?? 0));
        const compared = primary || bd * (y - (this.#values[count] ?? 0));
        if (compared > 0 || (compared === 0 && id >= (this.#ids[0] ?? 0))) continue;
      }
      const slot = this.#size < count ? this.#size++ : 0;
      this.#ids[slot] = id;
      this.#values[slot] = x;
      this.#values[count + slot] = y;
      this.#repair(slot);
    }
    return true;
  }
  offer(columns: readonly FlatVector[], first: number, length: number): void {
    if (columns.length !== this.spec.keys.length) throw new TypeError("group rank width");
    if (this.#dense(columns, first, length)) return;
    const { count, keys } = this.spec;
    for (let row = 0; row < length; row++) {
      const id = first + row;
      if (this.#size === count) {
        let compared = 0;
        for (let k = 0; k < keys.length; k++) {
          const column = columns[k],
            key = keys[k];
          if (!column || !key) throw new Error("group top-N width");
          compared = this.#compare(this.#value(column, row), this.#values[k * count] ?? 0, key);
          if (compared) break;
        }
        if (compared > 0 || (compared === 0 && id >= (this.#ids[0] ?? 0))) continue;
      }
      const slot = this.#size < count ? this.#size++ : 0;
      this.#ids[slot] = id;
      for (let k = 0; k < keys.length; k++) {
        const column = columns[k];
        if (!column) throw new Error("group top-N column");
        this.#values[k * count + slot] = this.#value(column, row);
      }
      this.#repair(slot);
    }
  }
  winnerIds(): Int32Array {
    return this.#ids.subarray(0, this.#size);
  }
  #compareDirectKey(col: RankColumn, key: SortColumn, a: number, b: number): number {
    switch (col.kind) {
      case "count": {
        const av = col.values[a] ?? 0;
        const bv = col.values[b] ?? 0;
        const ord = av < bv ? -1 : av > bv ? 1 : 0;
        return key.direction === "asc" ? ord : -ord;
      }
      case "i32": {
        const an = a === col.nullId;
        const bn = b === col.nullId;
        if (an || bn) return an === bn ? 0 : an === (key.nulls === "first") ? -1 : 1;
        const av = col.values[a] ?? 0;
        const bv = col.values[b] ?? 0;
        const ord = av < bv ? -1 : av > bv ? 1 : 0;
        return key.direction === "asc" ? ord : -ord;
      }
      case "f64": {
        const an = (col.has[a] ?? 0) === 0;
        const bn = (col.has[b] ?? 0) === 0;
        if (an || bn) return an === bn ? 0 : an === (key.nulls === "first") ? -1 : 1;
        const av = col.values[a] ?? 0;
        const bv = col.values[b] ?? 0;
        const aNaN = av !== av;
        const bNaN = bv !== bv;
        let ord: number;
        if (aNaN || bNaN) ord = aNaN === bNaN ? 0 : aNaN ? 1 : -1;
        else ord = av < bv ? -1 : av > bv ? 1 : 0;
        return key.direction === "asc" ? ord : -ord;
      }
      case "bytes": {
        const an = a === col.nullId;
        const bn = b === col.nullId;
        if (an || bn) return an === bn ? 0 : an === (key.nulls === "first") ? -1 : 1;
        const ord = col.compare(a, b);
        return key.direction === "asc" ? ord : -ord;
      }
    }
  }
  #compareDirectIds(sources: readonly RankColumn[], a: number, b: number): number {
    const keys = this.spec.keys;
    for (let k = 0; k < keys.length; k++) {
      const col = sources[k];
      const key = keys[k];
      if (!col || !key) throw new Error("group top-N key");
      const c = this.#compareDirectKey(col, key, a, b);
      if (c !== 0) return c;
    }
    return a - b;
  }
  #repairDirect(sources: readonly RankColumn[], slot: number): void {
    const ids = this.#ids;
    const size = this.#size;
    if (slot !== 0) {
      while (slot > 0) {
        const parent = (slot - 1) >>> 1;
        if (this.#compareDirectIds(sources, ids[slot] ?? 0, ids[parent] ?? 0) <= 0) break;
        const tmp = ids[slot] ?? 0;
        ids[slot] = ids[parent] ?? 0;
        ids[parent] = tmp;
        slot = parent;
      }
    } else {
      for (;;) {
        const left = slot * 2 + 1;
        if (left >= size) break;
        const right = left + 1;
        const worst =
          right < size && this.#compareDirectIds(sources, ids[right] ?? 0, ids[left] ?? 0) > 0
            ? right
            : left;
        if (this.#compareDirectIds(sources, ids[worst] ?? 0, ids[slot] ?? 0) <= 0) break;
        const tmp = ids[slot] ?? 0;
        ids[slot] = ids[worst] ?? 0;
        ids[worst] = tmp;
        slot = worst;
      }
    }
  }
  /** Zero-allocation ranking directly over GroupTable and Accumulator arrays. */
  offerDirect(sources: readonly RankColumn[], first: number, length: number): void {
    const { count, keys } = this.spec;
    if (sources.length !== keys.length) throw new TypeError("group rank width");
    const end = first + length;
    const ids = this.#ids;
    // Specialized fast path 1: (count, non-null i32) — e.g. ORDER BY n DESC, i02 ASC LIMIT 100.
    if (
      keys.length === 2 &&
      sources[0]?.kind === "count" &&
      sources[1]?.kind === "i32" &&
      sources[1].nullId < 0
    ) {
      const counts = sources[0].values;
      const ints = sources[1].values;
      const desc0 = keys[0]?.direction === "desc";
      const desc1 = keys[1]?.direction === "desc";
      let id = first;
      while (id < end && this.#size < count) {
        const slot = this.#size++;
        ids[slot] = id++;
        this.#repairDirect(sources, slot);
      }
      if (id >= end) return;
      let rootId = ids[0] ?? 0;
      let root0 = counts[rootId] ?? 0;
      let root1 = ints[rootId] ?? 0;
      if (desc0 && !desc1) {
        // Common hot case: COUNT(*) DESC, i32 ASC (inlined max-heap sift-down).
        for (; id < end; id++) {
          const x = counts[id] ?? 0;
          if (x < root0) continue;
          if (x === root0) {
            const y = ints[id] ?? 0;
            if (y > root1 || (y === root1 && id >= rootId)) continue;
          }
          // Sift `id` down from slot 0: worse element = smaller count, or larger int, or larger id.
          const iy = ints[id] ?? 0;
          let slot = 0;
          for (;;) {
            const left = slot * 2 + 1;
            if (left >= count) break;
            let worst = left;
            let wId = ids[left] ?? 0;
            let w0 = counts[wId] ?? 0;
            let w1 = ints[wId] ?? 0;
            const right = left + 1;
            if (right < count) {
              const rId = ids[right] ?? 0;
              const r0 = counts[rId] ?? 0;
              if (r0 < w0) {
                worst = right;
                wId = rId;
                w0 = r0;
                w1 = ints[rId] ?? 0;
              } else if (r0 === w0) {
                const r1 = ints[rId] ?? 0;
                if (r1 > w1 || (r1 === w1 && rId > wId)) {
                  worst = right;
                  wId = rId;
                  w0 = r0;
                  w1 = r1;
                }
              }
            }
            if (w0 > x || (w0 === x && (w1 < iy || (w1 === iy && wId <= id)))) break;
            ids[slot] = wId;
            slot = worst;
          }
          ids[slot] = id;
          rootId = ids[0] ?? 0;
          root0 = counts[rootId] ?? 0;
          root1 = ints[rootId] ?? 0;
        }
        return;
      }
      for (; id < end; id++) {
        const x = counts[id] ?? 0;
        if (desc0) {
          if (x < root0) continue;
        } else if (x > root0) continue;
        if (x === root0) {
          const y = ints[id] ?? 0;
          if (desc1 ? y < root1 : y > root1) continue;
          if (y === root1 && id >= rootId) continue;
        }
        ids[0] = id;
        this.#repairDirect(sources, 0);
        rootId = ids[0];
        root0 = counts[rootId] ?? 0;
        root1 = ints[rootId] ?? 0;
      }
      return;
    }
    // Specialized fast path 2: (f64, bytes) — e.g. ORDER BY s DESC, h00 ASC LIMIT 100.
    // Non-matching finite sums reject in one float compare without reading byte keys.
    if (keys.length === 2 && sources[0]?.kind === "f64" && sources[1]?.kind === "bytes") {
      const sums = sources[0].values;
      const has = sources[0].has;
      const desc0 = keys[0]?.direction === "desc";
      const nullsFirst0 = keys[0]?.nulls === "first";
      let id = first;
      while (id < end && this.#size < count) {
        const slot = this.#size++;
        ids[slot] = id++;
        this.#repairDirect(sources, slot);
      }
      if (id >= end) return;
      let rootId = ids[0] ?? 0;
      let rootSum = sums[rootId] ?? 0;
      let rootValid = (has[rootId] ?? 0) !== 0 && rootSum === rootSum;
      if (desc0) {
        for (; id < end; id++) {
          if (rootValid) {
            if ((has[id] ?? 0) !== 0) {
              if ((sums[id] ?? 0) < rootSum) continue;
            } else if (!nullsFirst0) {
              continue;
            }
          }
          if (this.#compareDirectIds(sources, id, rootId) >= 0) continue;
          ids[0] = id;
          this.#repairDirect(sources, 0);
          rootId = ids[0];
          rootSum = sums[rootId] ?? 0;
          rootValid = (has[rootId] ?? 0) !== 0 && rootSum === rootSum;
        }
      } else {
        for (; id < end; id++) {
          if (rootValid) {
            if ((has[id] ?? 0) !== 0) {
              if ((sums[id] ?? 0) > rootSum) continue;
            } else if (!nullsFirst0) {
              continue;
            }
          }
          if (this.#compareDirectIds(sources, id, rootId) >= 0) continue;
          ids[0] = id;
          this.#repairDirect(sources, 0);
          rootId = ids[0];
          rootSum = sums[rootId] ?? 0;
          rootValid = (has[rootId] ?? 0) !== 0 && rootSum === rootSum;
        }
      }
      return;
    }
    // General direct ranking over 1..4 keys.
    for (let id = first; id < end; id++) {
      if (this.#size === count) {
        if (this.#compareDirectIds(sources, id, ids[0] ?? 0) >= 0) continue;
        ids[0] = id;
        this.#repairDirect(sources, 0);
      } else {
        const slot = this.#size++;
        ids[slot] = id;
        this.#repairDirect(sources, slot);
      }
    }
  }
  close(): void {
    this.#memory.close();
  }
}
