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
import type { Grant } from "../memory/governor.js";
import type { ScalarExpr, Rel } from "../ir/ir.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { isValidSlot } from "./kernels/vectors.js";
import type { MaybePromise } from "../access/key-index.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import type { HashJoin } from "./join.js";
import type { Operator, Transfer } from "./pipeline.js";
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

export interface JoinLookupContext {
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
