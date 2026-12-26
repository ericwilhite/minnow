/**
 * The filter and project operators under the pipeline driver: selection vectors (no row copies),
 * conjunct narrowing (a later conjunct never sees a rejected row), null predicates rejected, empty
 * batches skipped, and incoming transfers held until downstream readiness.
 */
import { describe, expect, it, vi } from "vitest";
import type { ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import type { Batch, FlatVector } from "../vector/vector.js";
import { FilterOperator, ProjectOperator, conjuncts } from "./filter.js";
import type { SlicedEvalNode } from "./kernels/json.js";
import { OutputArena } from "./kernels/vectors.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { ensureRowExpressionHost, isRowSuspension, RowRequest } from "./row-expr-host.js";
import {
  BOOL,
  I32,
  TEXT,
  UNCHARGED,
  call,
  cmp,
  col,
  lit,
  numbers,
  texts,
  valueAt,
} from "./kernels/test-support.js";
import {
  drive,
  type BatchSource,
  type Operator,
  type PushResult,
  type SourceItem,
} from "./pipeline.js";

const and = (...args: ScalarExpr[]): ScalarExpr => ({ op: "and", args, type: BOOL });
const int = (value: number) => lit(numbers(I32, [value]));

function context() {
  return { arena: new OutputArena(UNCHARGED, 2048), params: { slots: [] }, input: [I32] };
}

function source(
  batches: ReadonlyArray<ReadonlyArray<number | null>>,
  transfers?: { released: number },
): BatchSource {
  let next = 0;
  return {
    next(): SourceItem | null {
      const values = batches[next++];
      if (values === undefined) return null;
      const batch: Batch = {
        length: values.length,
        columns: [numbers(I32, values)],
        selection: null,
      };
      return transfers === undefined
        ? { batch }
        : { batch, transfer: { release: () => (transfers.released += 1) } };
    },
    abort: () => undefined,
  };
}

class Collect implements Operator {
  readonly rows: unknown[][] = [];
  pushes = 0;
  push(batch: Batch): PushResult {
    this.pushes += 1;
    const count = batch.selection === null ? batch.length : batch.selection.count;
    for (let k = 0; k < count; k++) {
      const row = batch.selection === null ? k : (batch.selection.rows[k] ?? 0);
      this.rows.push(batch.columns.map((column) => valueAt(column, row)));
    }
    return "ready";
  }
  ready(): Promise<void> {
    return Promise.resolve();
  }
  finish(): void {
    // nothing buffered
  }
  abort(): void {
    // nothing held
  }
}

/** A frozen task clock for runs expected to be synchronous (R23.5). */
const FROZEN = { now: () => 0 };

describe("filter and project", () => {
  // Runs expected synchronous use a frozen clock (`FROZEN`): only a real Promise can make them
  // async, whatever the worker's task clock says (ruling R23.5).
  it("flattens nested ANDs into conjuncts", () => {
    const a = cmp(">", col(0, I32), int(1));
    expect(conjuncts(and(a, and(a, a)))).toHaveLength(3);
  });

  it("narrows conjunct by conjunct: no division by a rejected row's zero", () => {
    const predicate = and(
      cmp("<>", col(0, I32), int(20)),
      cmp(">", call("div", I32, int(100), call("sub", I32, col(0, I32), int(20))), int(0)),
    );
    const sink = new Collect();
    const project = new ProjectOperator([call("mul", I32, col(0, I32), int(2))], context(), sink);
    const run = drive(
      source([[20, 21, 19, null, 70]]),
      new FilterOperator(predicate, context(), project),
      undefined,
      { now: () => 0 }, // a frozen clock: only a real Promise could make it async
    );
    expect(run).toBeUndefined(); // fully synchronous
    expect(sink.rows).toEqual([[42], [140]]);
  });

  it("drops null predicates, skips empty batches, passes all-true batches without a selection", () => {
    const sink = new Collect();
    let selections = 0;
    const spy: Operator = {
      push: (batch) => {
        if (batch.selection !== null) selections += 1;
        return sink.push(batch);
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    void drive(
      source([
        [1, 2],
        [null, 0],
        [5, null],
      ]),
      new FilterOperator(cmp(">", col(0, I32), int(0)), context(), spy),
      undefined,
      FROZEN,
    );
    expect(sink.rows).toEqual([[1], [2], [5]]);
    expect(sink.pushes).toBe(2);
    expect(selections).toBe(1);
  });

  it("rejects null predicate rows whatever their garbage says", () => {
    const sink = new Collect();
    const batch: Batch = { length: 3, columns: [numbers(I32, [1, null, 2], 99)], selection: null };
    const one: BatchSource = {
      next: (() => {
        let sent = false;
        return () => (sent ? null : ((sent = true), { batch }));
      })(),
      abort: () => undefined,
    };
    void drive(
      one,
      new FilterOperator(cmp(">", col(0, I32), int(0)), context(), sink),
      undefined,
      FROZEN,
    );
    expect(sink.rows).toEqual([[1], [2]]);
  });

  it("holds an incoming transfer until downstream is ready", async () => {
    const transfers = { released: 0 };
    let unblock: () => void = () => undefined;
    let blocked = true;
    const slow: Operator = {
      push: () => (blocked ? "blocked" : "ready"),
      ready: () =>
        new Promise<void>((resolve) => {
          unblock = () => {
            blocked = false;
            resolve();
          };
        }),
      finish: () => undefined,
      abort: () => undefined,
    };
    const run = drive(
      source([[1], [2]], transfers),
      new FilterOperator(cmp(">", col(0, I32), int(0)), context(), slow),
      undefined,
      FROZEN,
    );
    expect(transfers.released).toBe(0);
    unblock();
    await run;
    expect(transfers.released).toBe(2);
  });

  it.each([
    [64 << 10, 10_000],
    [16 << 10, 5_000],
  ])(
    "borrows for many rows at once where no memory is free (at most %i bytes)",
    async (lendable, wide) => {
      const rows = Array.from({ length: 300 }, (_, k) =>
        k === 150 ? "w".repeat(wide) : `row ${String(k)} ${"x".repeat(100)}`,
      );
      let used = 0;
      let room = Infinity;
      const loans: number[] = [];
      const seen: unknown[] = [];
      const charge = {
        allocate: (bytes: number) => used + bytes <= room && ((used += bytes), true),
        free: (bytes: number) => {
          used -= bytes;
        },
      };
      const arena = new OutputArena(charge, 512);
      const project = new ProjectOperator(
        [call("upper", TEXT, col(0, TEXT)), call("lower", TEXT, col(0, TEXT))],
        { arena, params: { slots: [] }, input: [TEXT] },
        {
          push: ({ columns: [upper, lower], selection, length }) => {
            for (let k = 0; k < (selection?.count ?? length); k++) {
              const row = selection?.rows[k] ?? k;
              if (upper && lower)
                seen.push(`${String(valueAt(upper, row))}${String(valueAt(lower, row))}`);
            }
            return "ready";
          },
          ready: () => Promise.resolve(),
          finish: () => undefined,
          abort: () => undefined,
        },
        {
          available: () => 0,
          signal: new AbortController().signal,
          grow: (bytes) => {
            if (bytes > lendable) return Promise.reject(new MemoryAdmissionError("rows", bytes, 0));
            loans.push(bytes);
            room += bytes;
            return Promise.resolve({ bytes, repay: () => void (room -= bytes) });
          },
        },
      );
      // What the expressions keep is theirs; from here on there is only what is borrowed.
      const kept = (room = used);
      project.push({ length: rows.length, selection: null, columns: [texts(rows)] });
      await project.ready();
      expect(seen).toEqual(rows.map((row) => row.toUpperCase() + row.toLowerCase()));
      expect({ used, room }).toEqual({ used: kept, room: kept });
      // Where the large loan is refused, the rows go one by one: two loans each, one an expression.
      expect(loans.length).toBeLessThanOrEqual(lendable === 64 << 10 ? 40 : 2 * rows.length);
    },
  );

  it("reads parameters bound after compilation", () => {
    const params = { slots: [numbers(I32, [3])] as FlatVector[] };
    const sink = new Collect();
    const filter = new FilterOperator(
      cmp(">", col(0, I32), { op: "param", slot: 0, type: I32 }),
      { ...context(), params },
      sink,
    );
    void drive(source([[1, 5]]), filter, undefined, FROZEN);
    params.slots = [numbers(I32, [0])];
    void drive(source([[1, 5]]), filter, undefined, FROZEN);
    expect(sink.rows).toEqual([[5], [1], [5]]);
  });

  it("discards a suspended row-expression generator on retire (kills q6-suspended-job-not-discarded)", () => {
    const arena = new OutputArena({ allocate: () => true, free: () => undefined }, 8);
    const host = ensureRowExpressionHost(arena);
    let discarded = false;
    const node: SlicedEvalNode = {
      *run() {
        try {
          yield;
          return numbers(I32, [1]);
        } finally {
          discarded = true;
        }
      },
      reset() {
        // No state to reset in this stub node.
      },
      discard(job) {
        job.return(numbers(I32, [1]));
      },
    };
    host.memory(node);
    let caught: unknown;
    const previous = host.beginSuspendable();
    try {
      host.evaluate(node, { length: 1, selection: null, columns: [] }, null);
    } catch (error) {
      caught = error;
    } finally {
      host.endSuspendable(previous);
    }
    expect(isRowSuspension(caught)).toBe(true);
    expect(discarded).toBe(false);
    host.retire();
    expect(discarded).toBe(true);
    arena.close();
  });

  it("stops delivery if FilterOperator is aborted before resumeAsync resolves (kills q6-filter-resume-ignores-abort)", async () => {
    const JSONB: PhysicalType = { kind: "json", binary: true };
    const arena = new OutputArena({ allocate: () => true, free: () => undefined }, 8);
    const host = ensureRowExpressionHost(arena);
    const enc = new TextEncoder();
    const doc = enc.encode('{"a": 1}');
    const colVec: FlatVector = {
      form: "flat",
      type: JSONB,
      length: 1,
      validity: null,
      data: { layout: "varlen", bytes: doc, offsets: new Int32Array([0, doc.length]) },
    };
    const batch = { length: 1, selection: null, columns: [colVec, colVec] };
    let pushed = 0;
    const sink: Operator = {
      push: () => {
        pushed++;
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const filter = new FilterOperator(
      {
        op: "call",
        fn: "jsonb_contains",
        args: [
          { op: "column", index: 0, type: JSONB },
          { op: "column", index: 1, type: JSONB },
        ],
        type: BOOL,
      },
      { arena, input: [JSONB, JSONB], params: { slots: [] } },
      sink,
      host,
    );
    const origEval = host.evaluate.bind(host);
    let suspendedOnce = false;
    vi.spyOn(host, "evaluate").mockImplementation((node, evalBatch, rows) => {
      if (!suspendedOnce && host.volatileEpoch > 0 && !host.replaying) {
        suspendedOnce = true;
        const req = new RowRequest(node);
        req.batch = evalBatch;
        req.rows =
          rows === null
            ? null
            : { rows: new Uint16Array(rows.rows.subarray(0, rows.count)), count: rows.count };
        req.job = null;
        throw req;
      }
      return origEval(node, evalBatch, rows);
    });
    const origResume = host.resumeAsync.bind(host);
    const lateAbort = new Error("late abort after resume");
    vi.spyOn(host, "resumeAsync").mockImplementation(async (req, fn) => {
      const out = await origResume(req, fn);
      filter.abort(lateAbort);
      return out;
    });
    try {
      const res = filter.push(batch);
      expect(res).toBe("blocked");
      await expect(filter.ready()).rejects.toThrow("late abort after resume");
      expect(pushed).toBe(0);
    } finally {
      vi.restoreAllMocks();
      arena.close();
    }
  });
});
