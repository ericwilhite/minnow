/**
 * Key slots (`JoinRel.keySlots`): a hash join's distinct build keys as an array parameter its probe
 * side reads (`key = ANY(slot)`), so that the probe side produces only what the build side can
 * match. The value is a filter, never the comparison itself: a slot left NULL keeps every row.
 */
import { encodeArrayValue, type ArrayElement } from "../vector/array-value.js";
import type { MaybePromise } from "../access/key-index.js";
import type { Batch, FlatVector } from "../vector/vector.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { Grant } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import { vectorSlotToArrayElement } from "./kernels/array.js";
import { nullParameter } from "./parameters.js";
import type { Operator, PushResult, Transfer } from "./pipeline.js";
import type { QueryRuntime } from "./run.js";

/**
 * The largest array a slot holds. The scans that read a slot reserve its lookup table at this size
 * before the keys are known, so it follows the memory cap: 64 KiB (4,096 uuids) at the default
 * 256 MiB, 16 KiB at 64 MiB.
 */
export function keySlotBytes(capBytes: number): number {
  return Math.min(64 * 1024, Math.floor(capBytes / 4096));
}

/** An encoded array's bytes besides its elements (`encodeArrayValue`, one dimension). */
const ARRAY_HEADER = 32;
/** Accounted beside the encoded elements while they are collected: a Set entry and its value. */
const ENTRY_BYTES = 96;

/**
 * The encoded lists that a statement holds without asking for memory. One reader of a slot holds
 * at least this much that it does not use, whatever the number of keys: an index lookup its
 * metadata (`indexMetadata`), for keys that it reads from the list, and a filter or a scan the
 * lookup table of a slot of the largest size. The lookups of a statement share one such room, so
 * its lists have it once, together.
 */
function freeBytes(capBytes: number): number {
  return Math.min(32 * 1024, 4 * keySlotBytes(capBytes));
}
/** What the lists of an execution hold of `freeBytes`. */
const freeHeld = new WeakMap<QueryRuntime, number>();

/** One character per byte: an identity, never text. */
const decoder = new TextDecoder("latin1", { ignoreBOM: true });

/** One slot's distinct keys while the build side runs; null once they are too many. */
export class KeySet {
  readonly #limit: number;
  #keys: Map<string | number | bigint, ArrayElement> | null = new Map();
  #bytes = ARRAY_HEADER;
  constructor(limit: number) {
    this.#limit = limit;
  }
  /** Bytes to charge for collecting the keys and encoding them once. */
  get heldBytes(): number {
    return this.#keys === null ? 0 : 2 * this.#bytes + ENTRY_BYTES * this.#keys.size;
  }
  /** The size of the keys as an encoded array. */
  get encodedBytes(): number {
    return this.#keys === null ? 0 : this.#bytes;
  }
  add(value: ArrayElement): void {
    if (this.#keys === null) return;
    const identity =
      value instanceof Uint8Array ? decoder.decode(value) : (value as number | bigint);
    if (this.#keys.has(identity)) return;
    this.#bytes += value instanceof Uint8Array ? value.length + 4 : 8;
    if (this.#bytes > this.#limit) {
      this.#keys = null;
      return;
    }
    // A batch's bytes are borrowed until its push returns.
    this.#keys.set(identity, value instanceof Uint8Array ? value.slice() : value);
  }
  get overflowed(): boolean {
    return this.#keys === null;
  }
  /** Lets go of the keys, whose slot is filled, and takes no more. */
  release(): void {
    this.#keys = null;
  }
  /** The keys as an encoded array, or null when they are too many. */
  encode(element: PhysicalType): Uint8Array | null {
    if (this.#keys === null) return null;
    const elements = [...this.#keys.values()];
    return encodeArrayValue(
      element,
      elements.length === 0
        ? { dimensions: [], lowerBounds: [], elements }
        : { dimensions: [elements.length], lowerBounds: [1], elements },
    );
  }
}

/**
 * The keys noted so far, per execution and join. A producer phase that is cut while the build side
 * runs opens the join again and restores the rows it had: the keys of those rows are kept here.
 */
const collected = new WeakMap<QueryRuntime, Map<number, readonly KeySet[]>>();

export function keySetsOf(runtime: QueryRuntime, joinId: number, slots: number): readonly KeySet[] {
  let joins = collected.get(runtime);
  if (joins === undefined) {
    joins = new Map<number, readonly KeySet[]>();
    collected.set(runtime, joins);
  }
  let sets = joins.get(joinId);
  if (sets === undefined) {
    const limit = keySlotBytes(runtime.governor.capBytes);
    joins.set(joinId, (sets = Array.from({ length: slots }, () => new KeySet(limit))));
  }
  return sets;
}

export interface KeySlotSource {
  readonly slot: number;
  /** The key's column in the build input. */
  readonly column: number;
  readonly type: PhysicalType;
}

/** Notes the keys of the rows on their way into a join's build side. */
export class KeySlotTap implements Operator {
  readonly #sources: readonly KeySlotSource[];
  readonly #sets: readonly KeySet[];
  readonly #build: Operator;
  constructor(sources: readonly KeySlotSource[], sets: readonly KeySet[], build: Operator) {
    this.#sources = sources;
    this.#sets = sets;
    this.#build = build;
  }
  push(batch: Batch, transfer?: Transfer): PushResult {
    const { selection } = batch;
    const count = selection === null ? batch.length : selection.count;
    for (const [index, { column }] of this.#sources.entries()) {
      const set = this.#sets[index],
        vector = batch.columns[column];
      if (set === undefined || vector === undefined) throw new TypeError("Missing key column");
      for (let k = 0; k < count && !set.overflowed; k += 1) {
        const value = vectorSlotToArrayElement(
          vector,
          selection === null ? k : (selection.rows[k] ?? 0),
        );
        if (value !== null) set.add(value);
      }
    }
    return this.#build.push(batch, transfer);
  }
  ready(): Promise<void> {
    return this.#build.ready();
  }
  finish(): MaybePromise<void> {
    return this.#build.finish();
  }
  abort(reason: unknown): void {
    this.#build.abort(reason);
  }
}

function arrayVector(element: PhysicalType, bytes: Uint8Array): FlatVector {
  return {
    form: "flat",
    type: { kind: "array", element },
    length: 1,
    validity: null,
    data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
  };
}

/**
 * Fills the slots of a join whose build side is complete; a refused array leaves its slot NULL.
 *
 * Short lists ask for no memory (`freeBytes`): a statement that fills the cap is given none, and
 * without the keys of a small page the probe side computes every row.
 */
export function fillKeySlots(
  runtime: QueryRuntime,
  sources: readonly KeySlotSource[],
  sets: readonly KeySet[],
): void {
  for (const [index, { slot, type }] of sources.entries()) {
    if (runtime.initPlanValue(slot) !== undefined) continue;
    const set = sets[index];
    let bytes: Uint8Array | null = null;
    let grant: Grant | null = null;
    if (set !== undefined && !set.overflowed) {
      const held = (freeHeld.get(runtime) ?? 0) + set.encodedBytes;
      const free = held <= freeBytes(runtime.governor.capBytes);
      if (free) freeHeld.set(runtime, held);
      else
        grant = runtime.governor.tryAdmit({
          label: `query#${String(runtime.request.queryId)}/key-slot#${String(slot)}`,
          minimumBytes: set.heldBytes,
          spillable: false,
        });
      if (free || grant !== null) bytes = set.encode(type);
      set.release();
    }
    // `bytes: 0`: the scans that read the slot reserved its lookup table already
    // (`keySlotBytes`); it is no input of the statement that would widen other operators.
    runtime.setInitPlanValue(
      slot,
      {
        vector:
          bytes === null
            ? nullParameter({ kind: "array", element: type })
            : arrayVector(type, bytes),
        bytes: 0,
      },
      grant ?? undefined,
    );
  }
}

/**
 * `filter` with its key-slot tests decided, now that the slots are filled: `key = ANY(slot) OR slot
 * IS NULL` is the array test alone, or nothing when the slot stayed NULL. Null keeps every row.
 */
export function bindKeySlots(
  filter: ScalarExpr | null,
  keySlots: ReadonlySet<number>,
  slots: readonly FlatVector[],
): ScalarExpr | null {
  if (filter === null || keySlots.size === 0) return filter;
  const conjuncts: ScalarExpr[] = [];
  for (const conjunct of filter.op === "and" ? filter.args : [filter]) {
    if (conjunct.op !== "or") {
      conjuncts.push(conjunct);
      continue;
    }
    /** The filled key slot an IS NULL test reads. */
    const tested = (arg: ScalarExpr): FlatVector | undefined =>
      arg.op === "isNull" && !arg.negated && arg.arg.op === "param" && keySlots.has(arg.arg.slot)
        ? slots[arg.arg.slot]
        : undefined;
    if (conjunct.args.some((arg) => (tested(arg)?.validity ?? null) !== null)) continue;
    const rest = conjunct.args.filter((arg) => tested(arg) === undefined);
    const [only, ...more] = rest;
    if (only === undefined) conjuncts.push(conjunct);
    else conjuncts.push(more.length === 0 ? only : { ...conjunct, args: rest });
  }
  const [first, ...more] = conjuncts;
  if (first === undefined) return null;
  return more.length === 0 ? first : { op: "and", args: conjuncts, type: { kind: "bool" } };
}
