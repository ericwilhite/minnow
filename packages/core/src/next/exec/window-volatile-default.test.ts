/** PG nextval proves the number and order of demanded volatile offset and default evaluations. */
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { createReach, WINDOW_VOLATILE_DEFAULT_REACH } from "../../testing/reach.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ArraySource, CollectSink, INT, batchesOf } from "./join-fixtures.js";
import { WindowOperator, windowMinimumBytes, type WindowFunctionSpec } from "./window.js";
import { LimitOperator } from "./limit.js";
import { drive, yieldTask, type Operator } from "./pipeline.js";
import { Charge } from "./spill-pool.js";
import type { Batch, Vector, DictionaryVector } from "../vector/vector.js";
import { slotOf, OutputArena } from "./kernels/vectors.js";

for (const seed of seedsFor("next-window-volatile-default", [0xb7a6, 0xb7a7]))
  it(`matches volatile PG offsets, defaults and counts (${String(seed)})`, async () => {
    const pg = new PGlite(),
      random = mulberry32(seed);
    const reach = createReach(`volatile default ${String(seed)}`, WINDOW_VOLATILE_DEFAULT_REACH);
    try {
      await pg.waitReady;
      await pg.exec("CREATE SEQUENCE shift_calls");
      await pg.exec("CREATE SEQUENCE offset_calls");
      let dictionaryId = seed * 1024;
      for (const n of [7, 24])
        for (const fn of ["lag", "lead"])
          for (const amount of [-2, 1, 999])
            for (const streamRows of [1, 10000])
              for (const dictionaryOffset of streamRows === 1 ? [false] : [false, true])
                for (const limit of [0, 1, 3, null]) {
                  reach.beginHistory();
                  reach.reach(fn === "lag" ? "lag" : "lead");
                  reach.reach(streamRows === 1 ? "streamed" : "resident");
                  const offset = random() < 0.5 ? 0 : 1;
                  if (limit === 0) reach.reach("zero demand");
                  if (offset) reach.reach("OFFSET");
                  const rows = Array.from({ length: n }, (_, id): [number, number | null] => [
                    id,
                    id % 4 === 0 ? null : id + 10,
                  ]);
                  await pg.exec("ALTER SEQUENCE shift_calls RESTART WITH 1");
                  const data = rows
                    .map((r) => `(${String(r[0])},${r[1] === null ? "NULL" : String(r[1])})`)
                    .join(",");
                  if (dictionaryOffset) {
                    reach.reach("dictionary offset validity");
                    reach.reach("non-volatile offset with volatile default");
                  }
                  const amountSql = dictionaryOffset
                    ? `CASE WHEN id%4=0 THEN NULL ELSE ${String(amount)} END`
                    : String(amount);
                  const sql = `SELECT ${fn}(x,${amountSql},nextval('shift_calls')::int) OVER(ORDER BY id) v FROM(VALUES ${data})t(id,x) ${limit === null ? "" : `LIMIT ${String(limit)}`} OFFSET ${String(offset)}`;
                  const expected = (await pg.query<{ v: number | null }>(sql)).rows.map((r) => r.v);
                  const counter = (
                    await pg.query<{ last_value: number; is_called: boolean }>(
                      "SELECT last_value,is_called FROM shift_calls",
                    )
                  ).rows[0];
                  if (counter === undefined) throw Error("missing PG counter");
                  const expectedCalls = counter.is_called ? counter.last_value : 0;
                  if (expectedCalls === 0) reach.reach("no default evaluation");
                  else reach.reach("default evaluation");
                  const types = [INT, INT],
                    gov = new Governor(64 << 20),
                    spill = new MemorySpillService();
                  const grant = await gov.admit({
                    label: "volatile shift",
                    minimumBytes: windowMinimumBytes(types) + 65536,
                    spillable: true,
                  });
                  const compiler = await gov.admit({
                    label: "volatile default",
                    minimumBytes: 65536,
                    spillable: false,
                  });
                  const arena = new OutputArena(new Charge(compiler), 2048),
                    out = arena.flat(INT).vector;
                  if (out.data.layout !== "i32") throw Error("int default");
                  const values = out.data.values;
                  let offsetValue: ((batch: Batch) => Vector) | undefined;
                  if (dictionaryOffset) {
                    const dictionary = arena.flat(INT).vector;
                    if (dictionary.data.layout !== "i32") throw Error("int offset");
                    dictionary.length = 1;
                    dictionary.data.values[0] = amount;
                    arena.take(2048 * 4 + 64 * 4);
                    const vector: DictionaryVector = {
                      form: "dictionary",
                      type: INT,
                      length: 0,
                      dictionary,
                      codes: new Int32Array(2048),
                      validity: new Uint32Array(64),
                      dictionaryId: ++dictionaryId,
                    };
                    const validity = vector.validity;
                    if (validity === null) throw Error("offset validity");
                    offsetValue = (batch) => {
                      vector.length = batch.length;
                      validity.fill(0);
                      const input = batch.columns[0];
                      if (input === undefined) throw Error("offset id");
                      for (let row = 0; row < batch.length; row++) {
                        const [flat, slot] = slotOf(input, row);
                        if (flat.data.layout !== "i32") throw Error("offset id type");
                        if ((flat.data.values[slot] ?? 0) % 4 !== 0)
                          validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
                      }
                      return vector;
                    };
                  }
                  const sink = new CollectSink();
                  let borrowed: Parameters<Operator["push"]>[0] | null = null;
                  const delayed: Operator = {
                    push(batch) {
                      borrowed = batch;
                      return "blocked";
                    },
                    async ready() {
                      await yieldTask();
                      if (borrowed === null) throw Error("missing borrowed rows");
                      sink.push(borrowed);
                      borrowed = null;
                    },
                    finish: () => sink.finish(),
                    abort: (r) => {
                      borrowed = null;
                      sink.abort(r);
                    },
                  };
                  const take = new LimitOperator(
                    limit ?? Number.MAX_SAFE_INTEGER,
                    offset,
                    arena,
                    delayed,
                  );
                  let calls = 0;
                  const actor = new WindowOperator(
                    {
                      types,
                      partitionBy: [],
                      orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
                      streamRows,
                      functions: [
                        {
                          fn,
                          arg: 1,
                          amount,
                          ...(offsetValue === undefined
                            ? {}
                            : { offsetValue, plainOffset: true as const }),
                          type: INT,
                          frame: null,
                          defaultValue(batch) {
                            out.length = batch.length;
                            const count = batch.selection?.count ?? batch.length;
                            for (let i = 0; i < count; i++)
                              values[batch.selection?.rows[i] ?? i] = ++calls;
                            return out;
                          },
                        },
                      ],
                    },
                    { grant, spill, queryId: 1, stopped: () => take.done },
                    take,
                  );
                  try {
                    await drive(
                      new ArraySource(batchesOf(types, rows, { batchRows: 3, skip: 2 })),
                      actor,
                    );
                    expect(
                      sink.rows.map((r) => r[2]),
                      sql,
                    ).toEqual(expected);
                    expect(calls, sql).toBe(expectedCalls);
                  } finally {
                    actor.abort(Error("test complete"));
                    await actor.closed;
                    arena.close();
                    compiler.close();
                    expect(gov.usedBytes).toBe(0);
                    expect(spill.bytesInUse).toBe(0);
                  }
                }

      // Volatile offset beside a non-volatile default, and combined multi-function / partitioned queries.
      for (const partitioned of [false, true])
        for (const mode of ["volatile-offset", "both-functions"] as const)
          for (const limit of [0, 1, 4, null]) {
            reach.beginHistory();
            reach.reach("resident");
            if (limit === 0) reach.reach("zero demand");
            if (partitioned) reach.reach("multiple partitions");
            if (mode === "volatile-offset")
              reach.reach("volatile offset with non-volatile default");
            else {
              reach.reach("volatile offset with non-volatile default");
              reach.reach("non-volatile offset with volatile default");
              reach.reach("multiple functions");
            }
            const n = 18;
            const offset = random() < 0.5 ? 0 : 1;
            if (offset) reach.reach("OFFSET");
            const rows = Array.from({ length: n }, (_, id): [number, number, number | null] => [
              id,
              id % 3,
              id % 4 === 0 ? null : id + 100,
            ]);
            const sorted = [...rows].sort((a, b) =>
              partitioned && a[1] !== b[1] ? a[1] - b[1] : a[0] - b[0],
            );
            const data = sorted
              .map(
                (r) => `(${String(r[0])},${String(r[1])},${r[2] === null ? "NULL" : String(r[2])})`,
              )
              .join(",");
            const over = partitioned ? "OVER(PARTITION BY p ORDER BY id)" : "OVER(ORDER BY id)";
            await pg.exec("ALTER SEQUENCE offset_calls RESTART WITH 1");
            await pg.exec("ALTER SEQUENCE shift_calls RESTART WITH 1");
            const sql =
              mode === "volatile-offset"
                ? `SELECT lag(x,(nextval('offset_calls')%4)::int,id+1000) ${over} a FROM(VALUES ${data})t(id,p,x) ${limit === null ? "" : `LIMIT ${String(limit)}`} OFFSET ${String(offset)}`
                : `SELECT lag(x,(nextval('offset_calls')%4)::int,id+1000) ${over} a, lead(x,id%3+1,nextval('shift_calls')::int) ${over} b FROM(VALUES ${data})t(id,p,x) ${limit === null ? "" : `LIMIT ${String(limit)}`} OFFSET ${String(offset)}`;
            const expectedRows = (await pg.query<{ a: number | null; b?: number | null }>(sql))
              .rows;
            const expected =
              mode === "volatile-offset"
                ? expectedRows.map((r) => [r.a])
                : expectedRows.map((r) => [r.a, r.b ?? null]);
            const offCtr = (
              await pg.query<{ last_value: number; is_called: boolean }>(
                "SELECT last_value,is_called FROM offset_calls",
              )
            ).rows[0];
            const defCtr = (
              await pg.query<{ last_value: number; is_called: boolean }>(
                "SELECT last_value,is_called FROM shift_calls",
              )
            ).rows[0];
            const expectedOffCalls = offCtr?.is_called ? offCtr.last_value : 0;
            const expectedDefCalls = defCtr?.is_called ? defCtr.last_value : 0;

            const types = [INT, INT, INT],
              gov = new Governor(64 << 20),
              spill = new MemorySpillService();
            const grant = await gov.admit({
              label: "volatile offset mix",
              minimumBytes: windowMinimumBytes(types, 2) + 65536,
              spillable: true,
            });
            const compiler = await gov.admit({
              label: "volatile offset mix compiler",
              minimumBytes: 65536,
              spillable: false,
            });
            const arena = new OutputArena(new Charge(compiler), 2048);
            const offVecA = arena.flat(INT).vector;
            const defVecA = arena.flat(INT).vector;
            const offVecB = arena.flat(INT).vector;
            const defVecB = arena.flat(INT).vector;
            if (
              offVecA.data.layout !== "i32" ||
              defVecA.data.layout !== "i32" ||
              offVecB.data.layout !== "i32" ||
              defVecB.data.layout !== "i32"
            )
              throw Error("int32 vectors");
            const offValsA = offVecA.data.values;
            const defValsA = defVecA.data.values;
            const offValsB = offVecB.data.values;
            const defValsB = defVecB.data.values;
            let offCalls = 0;
            let defCalls = 0;
            const fnA: WindowFunctionSpec = {
              fn: "lag",
              arg: 2,
              type: INT,
              frame: null,
              offsetValue(batch) {
                offVecA.length = batch.length;
                const count = batch.selection?.count ?? batch.length;
                for (let i = 0; i < count; i++) {
                  const row = batch.selection?.rows[i] ?? i;
                  offValsA[row] = ++offCalls % 4;
                }
                return offVecA;
              },
              defaultValue(batch) {
                defVecA.length = batch.length;
                const input = batch.columns[0];
                if (input === undefined) throw Error("missing id");
                const count = batch.selection?.count ?? batch.length;
                for (let i = 0; i < count; i++) {
                  const row = batch.selection?.rows[i] ?? i;
                  const [flat, slot] = slotOf(input, row);
                  if (flat.data.layout !== "i32") throw Error("id type");
                  defValsA[row] = (flat.data.values[slot] ?? 0) + 1000;
                }
                return defVecA;
              },
              plainDefault: true,
            };
            const fnB: WindowFunctionSpec = {
              fn: "lead",
              arg: 2,
              type: INT,
              frame: null,
              offsetValue(batch) {
                offVecB.length = batch.length;
                const input = batch.columns[0];
                if (input === undefined) throw Error("missing id");
                const count = batch.selection?.count ?? batch.length;
                for (let i = 0; i < count; i++) {
                  const row = batch.selection?.rows[i] ?? i;
                  const [flat, slot] = slotOf(input, row);
                  if (flat.data.layout !== "i32") throw Error("id type");
                  offValsB[row] = ((flat.data.values[slot] ?? 0) % 3) + 1;
                }
                return offVecB;
              },
              plainOffset: true,
              defaultValue(batch) {
                defVecB.length = batch.length;
                const count = batch.selection?.count ?? batch.length;
                for (let i = 0; i < count; i++) {
                  const row = batch.selection?.rows[i] ?? i;
                  defValsB[row] = ++defCalls;
                }
                return defVecB;
              },
            };
            const sink = new CollectSink();
            const take = new LimitOperator(limit ?? Number.MAX_SAFE_INTEGER, offset, arena, sink);
            const actor = new WindowOperator(
              {
                types,
                partitionBy: partitioned ? [1] : [],
                orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
                functions: mode === "volatile-offset" ? [fnA] : [fnA, fnB],
              },
              { grant, spill, queryId: 1, stopped: () => take.done },
              take,
            );
            try {
              await drive(new ArraySource(batchesOf(types, rows, { batchRows: 5 })), actor);
              const actual =
                mode === "volatile-offset"
                  ? sink.rows.map((r) => [r[3]])
                  : sink.rows.map((r) => [r[3], r[4]]);
              expect(actual, sql).toEqual(expected);
              expect(offCalls, `offset calls: ${sql}`).toBe(expectedOffCalls);
              expect(defCalls, `default calls: ${sql}`).toBe(expectedDefCalls);
            } finally {
              actor.abort(Error("test complete"));
              await actor.closed;
              arena.close();
              compiler.close();
              expect(gov.usedBytes).toBe(0);
              expect(spill.bytesInUse).toBe(0);
            }
          }

      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 120000);
