/**
 * `keep_value`, `keep_error` and `raise_kept` (ir/functions.ts): together they give each row the
 * value or the error that the expression alone gives it.
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { seedsFor } from "../../../testing/seeds.js";
import type { ScalarExpr } from "../../ir/ir.js";
import type { Batch, Selection, Vector } from "../../vector/vector.js";
import { ExecutionError, QueryCancelledError } from "../errors.js";
import { compileKept } from "./kept-errors.js";
import {
  batchOf,
  call,
  col,
  compileFor,
  constant,
  DATE,
  decimal,
  decimals,
  F64,
  I32,
  numbers,
  TEXT,
  texts,
  TS,
  UNCHARGED,
  valueAt,
} from "./test-support.js";
import { OutputArena, rowsIn, countIn, type Compiled } from "./vectors.js";

const kept = (x: ScalarExpr) =>
  [call("keep_value", x.type, x), call("keep_error", TEXT, x)] as const;
const cast = (input: ScalarExpr, type: ScalarExpr["type"]): ScalarExpr => ({
  op: "cast",
  input,
  type,
});

/** What `x` gives each active row alone, and what it gives when its errors are kept. */
function both(x: ScalarExpr, batch: Batch): { alone: unknown[]; together: unknown[] } {
  const types = batch.columns.map(({ type }) => type);
  const [value, error] = kept(x);
  const plain = compileFor(x, types);
  const values = compileFor(value, types).evaluate(batch, batch.selection);
  const errors = compileFor(error, types).evaluate(batch, batch.selection);
  const raising = compileFor(call("raise_kept", x.type, col(0, x.type), col(1, TEXT)), [
    x.type,
    TEXT,
  ]);
  const caught = (run: () => Vector, row: number): unknown => {
    try {
      return valueAt(run(), row);
    } catch (thrown) {
      if (!(thrown instanceof Error)) throw thrown;
      const { name, message, code, sqlState } = thrown as ExecutionError;
      return { type: thrown.constructor, name, message, code, sqlState };
    }
  };
  const active = [...rowsIn(batch.selection)].slice(0, countIn(batch.selection, batch.length));
  const only = (row: number): Selection => ({ rows: Uint16Array.of(row), count: 1 });
  return {
    alone: active.map((row) => caught(() => plain.evaluate(batch, only(row)), row)),
    together: active.map((row) =>
      caught(() => raising.evaluate(batchOf([values, errors]), only(row)), row),
    ),
  };
}

describe("errors as values", () => {
  for (const seed of seedsFor("next-kept-errors", [61_201, 61_202]))
    it(`gives each row its value or its error, for seed ${String(seed)}`, () => {
      const row = fc.oneof(
        { weight: 3, arbitrary: fc.integer({ min: 1, max: 9 }) },
        fc.constantFrom(0, 2_147_483_647, null),
      );
      const x = call("add", I32, call("div", I32, col(0, I32), col(1, I32)), col(0, I32));
      let raised = 0;
      fc.assert(
        fc.property(
          fc.array(fc.tuple(row, row, fc.boolean()), { minLength: 1, maxLength: 70 }),
          fc.boolean(),
          (rows, selected) => {
            const active = rows.flatMap(([, , on], index) => (on ? [index] : []));
            const batch = batchOf(
              [
                numbers(
                  I32,
                  rows.map(([a]) => a),
                ),
                numbers(
                  I32,
                  rows.map(([, b]) => b),
                ),
              ],
              selected ? { rows: Uint16Array.from(active), count: active.length } : null,
            );
            const { alone, together } = both(x, batch);
            raised += alone.filter((value) => typeof value === "object" && value !== null).length;
            expect(together).toEqual(alone);
          },
        ),
        { seed, numRuns: 200 },
      );
      expect(raised).toBeGreaterThan(100);
    });

  it("records no stack for a row that raises, and leaves the setting as it was", () => {
    const limits: number[] = [];
    const inner: Compiled = {
      type: I32,
      evaluate: () => {
        limits.push(Error.stackTraceLimit);
        throw new ExecutionError("no", "NO", "22000");
      },
    };
    const node = compileKept("keep_error", "x", () => inner, new OutputArena(UNCHARGED, 4));
    const batch = batchOf([numbers(I32, [1, 2, 3, 4])]);
    const before = Error.stackTraceLimit;
    Error.stackTraceLimit = 7;
    node.evaluate(batch, null);
    limits.push(Error.stackTraceLimit);
    Error.stackTraceLimit = before;
    expect(limits).toEqual([7, 0, 0, 0, 0, 0, 0, 7]);
  });

  it("keeps the class, SQLSTATE and message of every kind of data error", () => {
    const text = batchOf([texts(["7", "x\u0001y", null, "2024-02-31", "", "é".repeat(9)])]);
    for (const type of [I32, F64, DATE, TS, decimal(3, 1)]) {
      const { alone, together } = both(cast(col(0, TEXT), type), text);
      expect(together).toEqual(alone);
      expect(alone.some((value) => typeof value === "object" && value !== null)).toBe(true);
    }
    const specials = batchOf([decimals(decimal(null, null), ["NaN", [5n, 0], "Infinity"])]);
    const integers = both(cast(col(0, decimal(null, null)), I32), specials);
    expect(integers.together).toEqual(integers.alone);
    expect(integers.alone).toMatchObject([{ sqlState: "0A000" }, 5, { sqlState: "0A000" }]);
    const floats = batchOf([numbers(F64, [1, Infinity, NaN, 1e300, null])]);
    for (const type of [I32, decimal(3, 1)]) {
      const { alone, together } = both(cast(col(0, F64), type), floats);
      expect(together).toEqual(alone);
    }
    const days = batchOf([numbers(DATE, [0, 5]), numbers(I32, [2_147_483_647, 1])]);
    const { alone, together } = both(call("add", DATE, col(0, DATE), col(1, I32)), days);
    expect(together).toEqual(alone);
  });

  it("shortens a message that quotes a long value", () => {
    const { together } = both(cast(col(0, TEXT), I32), batchOf([texts(["z".repeat(100_000)])]));
    const [error] = together as [ExecutionError];
    expect(error.sqlState).toBe("22P02");
    expect(error.message.length).toBeLessThan(2_000);
  });

  it("asks for memory at a batch only for more error text than it holds from the start", () => {
    const live: number[] = [];
    const charge = {
      allocate: (bytes: number) => live.push(bytes) > 0,
      free: (bytes: number) => void live.push(-bytes),
    };
    const arena = new OutputArena(charge, 64);
    const raising = (message: (row: number) => string): Compiled => ({
      type: I32,
      evaluate: (_, selection) => {
        throw new ExecutionError(message(rowsIn(selection)[0] ?? 0), "NO", "22000");
      },
    });
    const batch = batchOf([numbers(I32, Array<number>(64).fill(1))]);
    const one = compileKept(
      "keep_error",
      "one",
      () => raising(() => "\u20ac".repeat(9_000)),
      arena,
    );
    const many = compileKept(
      "keep_error",
      "many",
      () => raising((row) => String(row).repeat(500)),
      arena,
    );
    const held = arena.bytes;
    live.length = 0;
    one.evaluate(batch, null);
    expect(live).toEqual([]);
    many.evaluate(batch, null);
    expect(live).toHaveLength(1);
    expect(arena.bytes).toBeGreaterThan(held + 40_000);
    arena.retireVarlen();
    expect(arena.bytes).toBe(held);
  });

  it("computes a constant that raises for no active row", () => {
    const x = call("div", I32, col(0, I32), col(1, I32));
    const none = { rows: new Uint16Array(0), count: 0 };
    const batch = batchOf([constant(numbers(I32, [1]), 3), constant(numbers(I32, [0]), 3)]);
    expect(both(x, batch).together).toEqual(both(x, batch).alone);
    expect(both(x, { ...batch, selection: none }).together).toEqual([]);
  });

  describe("the pair of one expression", () => {
    const batch = batchOf([numbers(I32, [1, 2, 3])]);
    const counting = (evaluate: () => Vector) => {
      const arena = new OutputArena(UNCHARGED, 8);
      const compile = (): Compiled => ({ type: I32, evaluate });
      return [
        compileKept("keep_value", "x", compile, arena),
        compileKept("keep_error", "x", compile, arena),
      ] as const;
    };

    it("computes each batch once", () => {
      let runs = 0;
      const [value, error] = counting(() => {
        runs++;
        return numbers(I32, [1, 2, 3]);
      });
      for (let round = 1; round <= 3; round++) {
        value.evaluate(batch, null);
        error.evaluate(batch, null);
        expect(runs).toBe(round);
      }
      // The same function again reads new rows, though the batch is the same object.
      value.evaluate(batch, null);
      value.evaluate(batch, null);
      expect(runs).toBe(5);
    });

    it("raises at once what says nothing about a row", () => {
      const cancelled = new QueryCancelledError();
      const broken = new RangeError("a defect");
      for (const thrown of [cancelled, broken]) {
        const [value, error] = counting(() => {
          throw thrown;
        });
        expect(() => value.evaluate(batch, null)).toThrow(thrown);
        expect(() => error.evaluate(batch, null)).toThrow(thrown);
      }
    });
  });
});
