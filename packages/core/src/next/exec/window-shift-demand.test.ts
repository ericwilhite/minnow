/** leadlag_common reads a default only at an out-of-range output row. */
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { createReach, WINDOW_SHIFT_DELIVERY_REACH } from "../../testing/reach.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ArraySource, CollectSink, INT, batchesOf } from "./join-fixtures.js";
import { WindowOperator, windowMinimumBytes, type WindowFunctionSpec } from "./window.js";
import { LimitOperator } from "./limit.js";
import { drive, yieldTask, type Operator } from "./pipeline.js";
import { Charge } from "./spill-pool.js";
import { compileExpr, DeferredInitPlanError } from "./kernels/compile.js";
import { ExecutionError } from "./errors.js";
import { OutputArena } from "./kernels/vectors.js";
import { call, col, lit, numbers } from "./kernels/test-support.js";

const sqlState = (error: unknown): unknown => {
  if (typeof error === "object" && error !== null) {
    if ("sqlState" in error) return error.sqlState;
    if ("code" in error) return error.code;
  }
  throw error;
};
for (const seed of seedsFor("next-window-shift-delivery", [0xb7a2, 0xb7a3]))
  it(`delivers generated lazy defaults and plain offsets through both routes (${String(seed)})`, async () => {
    const pg = new PGlite();
    const random = mulberry32(seed);
    const reach = createReach(`shift delivery ${String(seed)}`, WINDOW_SHIFT_DELIVERY_REACH);
    try {
      await pg.waitReady;
      for (const n of [24, 2051])
        for (const fn of ["lag", "lead"])
          for (const streamRows of [1, 10000])
            for (const amount of [-2, 1, 999])
              for (const limit of [1, null]) {
                reach.beginHistory();
                reach.reach(fn === "lag" ? "lag" : "lead");
                reach.reach(streamRows === 1 ? "streamed" : "resident");
                reach.reach("NULL values");
                reach.reach("plain default");
                if (amount < 0) reach.reach("negative offset");
                if (amount > n) reach.reach("offset larger than partition");
                if (n > 2048) reach.reach("page boundary");
                if (limit === 1) reach.reach("default after demand");
                const rows = Array.from({ length: n }, (_, id): [number, number | null, number] => [
                  id,
                  id % 4 === 0 ? null : id - 7,
                  id - 1,
                ]);
                const sorted = [...rows];
                for (let i = rows.length - 1; i > 0; i--) {
                  const j = Math.floor(random() * (i + 1));
                  const a = rows[i],
                    b = rows[j];
                  if (a === undefined || b === undefined)
                    throw new RangeError("Invalid shuffled window row");
                  rows[i] = b;
                  rows[j] = a;
                }
                const data = sorted
                  .map((row) => `(${row.map((v) => (v === null ? "NULL" : String(v))).join(",")})`)
                  .join(",");
                let expected;
                try {
                  expected = {
                    values: (
                      await pg.query<{ v: number | null }>(
                        `SELECT ${fn}(x,${String(amount)},100/d) OVER(ORDER BY id) v FROM(VALUES ${data})t(id,x,d) ${limit === null ? "" : `LIMIT ${String(limit)}`}`,
                      )
                    ).rows.map((row) => row.v),
                  };
                } catch (error) {
                  expected = { error: sqlState(error) };
                  reach.reach("error before demand");
                }
                const types = [INT, INT, INT],
                  governor = new Governor(64 << 20),
                  spill = new MemorySpillService();
                const grant = await governor.admit({
                  label: "lazy shift",
                  minimumBytes: windowMinimumBytes(types) + 65536,
                  spillable: true,
                });
                const compilerGrant = await governor.admit({
                  label: "default compiler",
                  minimumBytes: 65536,
                  spillable: false,
                });
                const arena = new OutputArena(new Charge(compilerGrant), 2048);
                const expression = compileExpr(
                  call("div", INT, lit(numbers(INT, [100])), col(2, INT)),
                  { arena, input: types, params: { slots: [] } },
                );
                const sink = new CollectSink();
                let borrowed: Parameters<Operator["push"]>[0] | null = null;
                const consumer: Operator = {
                  push(batch) {
                    if (borrowed !== null) throw Error("push while borrowed");
                    borrowed = batch;
                    return "blocked";
                  },
                  async ready() {
                    await yieldTask();
                    if (borrowed === null) throw Error("missing borrowed batch");
                    sink.push(borrowed);
                    borrowed = null;
                  },
                  finish: () => sink.finish(),
                  abort: (reason) => {
                    borrowed = null;
                    sink.abort(reason);
                  },
                };
                const take = limit === null ? null : new LimitOperator(limit, 0, arena, consumer);
                const actor = new WindowOperator(
                  {
                    types,
                    partitionBy: [],
                    orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
                    sortPath: random() < 0.5 ? "sort" : "grouped",
                    streamRows,
                    functions: [
                      {
                        fn,
                        arg: 1,
                        amount,
                        type: INT,
                        frame: null,
                        defaultValue: (batch) => expression.evaluate(batch, batch.selection),
                        plainDefault: true,
                      },
                    ],
                  },
                  {
                    grant,
                    spill,
                    queryId: 1,
                    stopped: () => take?.done === true,
                    retireVarlen: () => arena.retireVarlen(),
                  },
                  take ?? consumer,
                );
                let actual;
                try {
                  await drive(
                    new ArraySource(batchesOf(types, rows, { batchRows: 137, skip: 3 })),
                    actor,
                  );
                  actual = { values: sink.rows.map((row) => row[3]) };
                } catch (error) {
                  actual = { error: sqlState(error) };
                } finally {
                  actor.abort(Error("test complete"));
                  await actor.closed;
                  arena.close();
                  compilerGrant.close();
                  expect(governor.usedBytes).toBe(0);
                  expect(spill.bytesInUse).toBe(0);
                }
                if (streamRows === 1) expect(actor.profile.streamedPartitions).toBeGreaterThan(0);
                expect(actual, JSON.stringify({ n, fn, streamRows, amount, limit })).toEqual(
                  expected,
                );
              }

      // Batched non-volatile offsets (NULL, negative, zero, large, erroring) + multiple functions + partitions.
      for (const partitioned of [false, true])
        for (const errorInOffset of [false, true])
          for (const limit of [0, 2, 6, null]) {
            reach.beginHistory();
            reach.reach("resident");
            reach.reach("plain offset");
            reach.reach("plain default");
            reach.reach("multiple functions");
            reach.reach("NULL offset");
            reach.reach("negative offset");
            reach.reach("zero offset");
            reach.reach("offset larger than partition");
            if (partitioned) reach.reach("multiple partitions");
            const offsets = [null, -2, 0, 1, 2, 99];
            const n = 24;
            // Columns: [id, p, x, off, d] where d=0 at id=5 triggers division by zero.
            const rows = Array.from(
              { length: n },
              (_, id): [number, number, number | null, number | null, number] => [
                id,
                id % 3,
                id % 5 === 0 ? null : id * 10,
                offsets[id % offsets.length] ?? null,
                id - 5,
              ],
            );
            const sorted = [...rows].sort((a, b) =>
              partitioned && a[1] !== b[1] ? a[1] - b[1] : a[0] - b[0],
            );
            const data = sorted
              .map((row) => `(${row.map((v) => (v === null ? "NULL" : String(v))).join(",")})`)
              .join(",");
            const over = partitioned ? "OVER(PARTITION BY p ORDER BY id)" : "OVER(ORDER BY id)";
            const sql = errorInOffset
              ? `SELECT lag(x,10/d,id+1) ${over} a, lead(x,off,id+2) ${over} b FROM(VALUES ${data})t(id,p,x,off,d) ${limit === null ? "" : `LIMIT ${String(limit)}`}`
              : `SELECT lag(x,off,100/d) ${over} a, lead(x,off,id+2) ${over} b FROM(VALUES ${data})t(id,p,x,off,d) ${limit === null ? "" : `LIMIT ${String(limit)}`}`;
            let expected;
            try {
              expected = {
                values: (await pg.query<{ a: number | null; b: number | null }>(sql)).rows.map(
                  (r) => [r.a, r.b],
                ),
              };
            } catch (error) {
              expected = { error: sqlState(error) };
              reach.reach("error before demand");
            }
            const types = [INT, INT, INT, INT, INT],
              governor = new Governor(64 << 20),
              spill = new MemorySpillService();
            const grant = await governor.admit({
              label: "plain offset shift",
              minimumBytes: windowMinimumBytes(types, 2) + 65536,
              spillable: true,
            });
            const compilerGrant = await governor.admit({
              label: "plain offset compiler",
              minimumBytes: 65536,
              spillable: false,
            });
            const arena = new OutputArena(new Charge(compilerGrant), 2048);
            const errOffset = compileExpr(call("div", INT, lit(numbers(INT, [10])), col(4, INT)), {
              arena,
              input: types,
              params: { slots: [] },
            });
            const colOffset = compileExpr(col(3, INT), {
              arena,
              input: types,
              params: { slots: [] },
            });
            const errDefault = compileExpr(
              call("div", INT, lit(numbers(INT, [100])), col(4, INT)),
              { arena, input: types, params: { slots: [] } },
            );
            const defA = compileExpr(call("add", INT, col(0, INT), lit(numbers(INT, [1]))), {
              arena,
              input: types,
              params: { slots: [] },
            });
            const defB = compileExpr(call("add", INT, col(0, INT), lit(numbers(INT, [2]))), {
              arena,
              input: types,
              params: { slots: [] },
            });
            const sink = new CollectSink();
            const take = limit === null ? null : new LimitOperator(limit, 0, arena, sink);
            const functions: readonly WindowFunctionSpec[] = errorInOffset
              ? [
                  {
                    fn: "lag",
                    arg: 2,
                    type: INT,
                    frame: null,
                    offsetValue: (batch) => errOffset.evaluate(batch, batch.selection),
                    plainOffset: true,
                    defaultValue: (batch) => defA.evaluate(batch, batch.selection),
                    plainDefault: true,
                  },
                  {
                    fn: "lead",
                    arg: 2,
                    type: INT,
                    frame: null,
                    offsetValue: (batch) => colOffset.evaluate(batch, batch.selection),
                    plainOffset: true,
                    defaultValue: (batch) => defB.evaluate(batch, batch.selection),
                    plainDefault: true,
                  },
                ]
              : [
                  {
                    fn: "lag",
                    arg: 2,
                    type: INT,
                    frame: null,
                    offsetValue: (batch) => colOffset.evaluate(batch, batch.selection),
                    plainOffset: true,
                    defaultValue: (batch) => errDefault.evaluate(batch, batch.selection),
                    plainDefault: true,
                  },
                  {
                    fn: "lead",
                    arg: 2,
                    type: INT,
                    frame: null,
                    offsetValue: (batch) => colOffset.evaluate(batch, batch.selection),
                    plainOffset: true,
                    defaultValue: (batch) => defB.evaluate(batch, batch.selection),
                    plainDefault: true,
                  },
                ];
            const actor = new WindowOperator(
              {
                types,
                partitionBy: partitioned ? [1] : [],
                orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
                functions,
              },
              {
                grant,
                spill,
                queryId: 1,
                stopped: () => take?.done === true,
                retireVarlen: () => arena.retireVarlen(),
              },
              take ?? sink,
            );
            let actual;
            try {
              await drive(new ArraySource(batchesOf(types, rows, { batchRows: 11 })), actor);
              actual = { values: sink.rows.map((r) => [r[5], r[6]]) };
            } catch (error) {
              actual = { error: sqlState(error) };
            } finally {
              actor.abort(Error("test complete"));
              await actor.closed;
              arena.close();
              compilerGrant.close();
              expect(governor.usedBytes).toBe(0);
              expect(spill.bytesInUse).toBe(0);
            }
            expect(actual, sql).toEqual(expected);
          }

      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 120000);

for (const streamRows of [1, 10_000])
  it(`runs the subquery a default reads at its first row, once (${streamRows === 1 ? "streamed" : "resident"})`, async () => {
    // lead(x, 3, default) over 24 rows: the last three rows read the default.
    const rows = Array.from({ length: 24 }, (_, id): [number] => [id]);
    for (const fails of [false, true])
      for (const volatile of [false, true])
        for (const limit of [21, null]) {
          const governor = new Governor(64 << 20);
          const spill = new MemorySpillService();
          const grant = await governor.admit({
            label: "subquery default",
            minimumBytes: windowMinimumBytes([INT], 2) + 65536,
            spillable: true,
          });
          const arena = new OutputArena(new Charge(grant), 2048);
          const sink = new CollectSink();
          const take = limit === null ? null : new LimitOperator(limit, 0, arena, sink);
          let value: number | null = null;
          let runs = 0;
          let calls = 0;
          const actor = new WindowOperator(
            {
              types: [INT],
              partitionBy: [],
              orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
              streamRows,
              functions: [
                {
                  fn: "lead",
                  arg: 0,
                  amount: 3,
                  type: INT,
                  frame: null,
                  defaultValue: (batch) => {
                    calls += batch.selection?.count ?? batch.length;
                    return numbers(INT, Array<number>(batch.length).fill(calls));
                  },
                  ...(volatile ? {} : { plainDefault: true as const }),
                },
                {
                  fn: "lead",
                  arg: 0,
                  amount: 3,
                  type: INT,
                  frame: null,
                  defaultValue: (batch) => {
                    if (value === null) throw new DeferredInitPlanError(4);
                    return numbers(INT, Array<number>(batch.length).fill(value));
                  },
                  plainDefault: true,
                },
              ],
            },
            {
              grant,
              spill,
              queryId: 1,
              stopped: () => take?.done === true,
              resolveInitPlan: async (slot) => {
                expect(slot).toBe(4);
                runs++;
                await yieldTask();
                if (fails) throw new ExecutionError("division by zero", "TEST", "22012");
                value = 77;
              },
            },
            take ?? sink,
          );
          const label = JSON.stringify({ fails, volatile, limit });
          const outcome = drive(new ArraySource(batchesOf([INT], rows)), actor);
          if (fails && limit === null)
            await expect(outcome, label).rejects.toMatchObject({ sqlState: "22012" });
          else await outcome;
          actor.abort(Error("test complete"));
          await actor.closed;
          arena.close();
          expect(governor.usedBytes).toBe(0);
          if (streamRows === 1) expect(actor.profile.streamedPartitions).toBe(1);
          const done = limit !== null || fails ? 21 : 24;
          expect(
            sink.rows.map((row) => row[2]),
            label,
          ).toEqual(rows.slice(0, done).map(([id]) => (id < 21 ? id + 3 : 77)));
          expect(runs, label).toBe(limit === null ? 1 : 0);
          if (volatile) expect(calls, label).toBe(limit !== null ? 0 : fails ? 1 : 3);
        }
  });
