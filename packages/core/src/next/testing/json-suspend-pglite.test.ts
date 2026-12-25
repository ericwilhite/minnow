/**
 * Generated parity tests for cooperative row-expression suspension (`RowExpressionHost`,
 * `FilterOperator`, `ProjectOperator`, and volatile kernels) under forced yields at every
 * checkpoint. PostgreSQL (PGlite) is the authority for rows, DML side effects, and SQLSTATEs.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, JSON_SUSPEND_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { MinnowDatabase } from "../owner/database.js";
import { compileExpr } from "../exec/kernels/compile.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import {
  ensureRowExpressionHost,
  RowExpressionHost,
  RowRequest,
} from "../exec/row-expr-host.js";
import { Slice } from "../exec/slices.js";
import type { SlicedEvalNode } from "../exec/kernels/json.js";
import type { Batch, FlatVector, Selection } from "../vector/vector.js";
import { PostgresPair } from "./postgres-pair.test-support.js";

const reach = createReach("json suspend", JSON_SUSPEND_REACH);

function installForcedRowYield(every: number): () => void {
  let tick = 0;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- bound via .call(this)
  const origDue = Slice.prototype.due;
  const dueSpy = vi.spyOn(Slice.prototype, "due").mockImplementation(function (this: Slice) {
    return ++tick % every === 0 || origDue.call(this);
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- bound via .call(this)
  const origEval = RowExpressionHost.prototype.evaluate;
  const evalSpy = vi.spyOn(RowExpressionHost.prototype, "evaluate").mockImplementation(function (
    this: RowExpressionHost,
    node: SlicedEvalNode,
    batch: Batch,
    rows: Selection | null,
  ) {
    if (this.volatileEpoch > 0 && !this.replaying && ++tick % every === 0) {
      const req = new RowRequest(node);
      req.batch = batch;
      req.rows =
        rows === null
          ? null
          : { rows: new Uint16Array(rows.rows.subarray(0, rows.count)), count: rows.count };
      req.job = null;
      throw req;
    }
    return origEval.call(this, node, batch, rows);
  });
  return () => {
    evalSpy.mockRestore();
    dueSpy.mockRestore();
  };
}

function withForcedYield<T>(every: number, fn: () => Promise<T>): Promise<T> {
  const restore = installForcedRowYield(every);
  return fn().finally(restore);
}

function makeSeededRandom(seed: number): () => number {
  let state = seed >>> 0 || 1;
  return () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) / 0x1_0000_0000;
  };
}

let pair: PostgresPair;
let seqDb: MinnowDatabase;

beforeAll(async () => {
  pair = await PostgresPair.open();
  await pair.run("CREATE TABLE j (id INT PRIMARY KEY, z INT, d JSONB)");
  await pair.run(`
    INSERT INTO j
    SELECT
      i,
      CASE WHEN i = 37 THEN 0 ELSE i END,
      ('{"a":"v' || i || '","o":{"k":"k' || i || '"},"p":"' || repeat('x', 200) || '"}')::jsonb
    FROM generate_series(1, 80) i
  `);
  await pair.run("CREATE TABLE dst (id INT, r INT)");
  await pair.pg.exec("CREATE SEQUENCE s_c1; CREATE SEQUENCE s_c2;");

  seqDb = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 128 * 1024 * 1024,
  });
  await seqDb.execute("CREATE TABLE j (id INT PRIMARY KEY, z INT, d JSONB)");
  await seqDb.execute(`
    INSERT INTO j
    SELECT
      i,
      CASE WHEN i = 37 THEN 0 ELSE i END,
      ('{"a":"v' || i || '","o":{"k":"k' || i || '"},"p":"' || repeat('x', 200) || '"}')::jsonb
    FROM generate_series(1, 80) i
  `);
  await seqDb.execute("CREATE SEQUENCE s_c1");
  await seqDb.execute("CREATE SEQUENCE s_c2");
});

afterAll(async () => {
  await seqDb.close();
  await pair.close();
});

it("generated forced-yield suspension matches PGlite across errors, LIMIT, init-plans, sequences, and concurrency", async () => {
  const scenario = fc.record({
    every: fc.constantFrom(1, 2, 3),
    limitKind: fc.constantFrom<"before" | "past">("before", "past"),
    kind: fc.constantFrom(
      "filter_downstream_error",
      "project_downstream_error",
      "insert_limit",
      "init_plan_retry",
      "sequence_retry",
      "nextval_json",
      "concurrent",
    ),
    offset: fc.integer({ min: 1, max: 10 }),
  });

  const seeds = seedsFor("json-suspend-pglite", [0x51a7, 0x9b3e]);
  for (const seed of seeds) {
    await fc.assert(
      fc.asyncProperty(scenario, async ({ every, limitKind, kind, offset }) => {
        reach.beginHistory();
        reach.reach(
          every === 1
            ? "forced yield every 1"
            : every === 2
              ? "forced yield every 2"
              : "forced yield every 3",
        );
        const limit = limitKind === "before" ? Math.min(20, 10 + offset) : 40 + offset;
        reach.reach(
          limitKind === "before" ? "LIMIT before error row succeeds" : "LIMIT past error row fails",
        );

        await withForcedYield(every, async () => {
          if (kind === "filter_downstream_error") {
            reach.reach("filter suspension with downstream data error");
            // FilterOperator suspends on d->>'a' and pushes directly into Project(10/z) -> Limit.
            const sql = `SELECT id, 10 / z AS r FROM j WHERE d->>'a' IS NOT NULL LIMIT ${String(limit)}`;
            if (limitKind === "past") {
              await pair.compare(sql);
            } else {
              const mRes = await pair.engine(sql);
              const pRes = await pair.postgres(sql);
              expect(mRes.error).toBe(pRes.error);
              if (mRes.error === undefined && pRes.error === undefined) {
                expect((mRes.rows as unknown[]).length).toBe((pRes.rows as unknown[]).length);
              }
            }
          } else if (kind === "project_downstream_error") {
            reach.reach("project suspension with downstream data error");
            // ProjectOperator suspends on d->>'a' and pushes into downstream Filter(10/z > 0) -> Limit.
            const sql = `SELECT id, a FROM (
              SELECT id, z, d->>'a' AS a FROM j
            ) sub WHERE 10 / z > 0 LIMIT ${String(limit)}`;
            if (limitKind === "past") {
              await pair.compare(sql);
            } else {
              const mRes = await pair.engine(sql);
              const pRes = await pair.postgres(sql);
              expect(mRes.error).toBe(pRes.error);
              if (mRes.error === undefined && pRes.error === undefined) {
                expect((mRes.rows as unknown[]).length).toBe((pRes.rows as unknown[]).length);
              }
            }
          } else if (kind === "insert_limit") {
            await pair.run("DELETE FROM dst");
            const insertSql = `INSERT INTO dst SELECT id, 10 / z FROM j WHERE d->>'a' IS NOT NULL LIMIT ${String(limit)}`;
            if (limitKind === "past") {
              reach.reach("INSERT SELECT aborted by downstream error under LIMIT");
              await pair.compare(insertSql);
              await pair.compare("SELECT count(*) FROM dst");
            } else {
              const mRes = await pair.engine(insertSql);
              const pRes = await pair.postgres(insertSql);
              expect(mRes.error).toBe(pRes.error);
              await pair.compare("SELECT count(*) FROM dst");
            }
          } else if (kind === "init_plan_retry") {
            reach.reach("init-plan retry with downstream error");
            const sql = `SELECT id, 10 / z AS r FROM j
              WHERE d->>'a' IS NOT NULL AND id >= (SELECT min(id) FROM j)
              LIMIT ${String(limit)}`;
            if (limitKind === "past") {
              await pair.compare(sql);
            } else {
              const mRes = await pair.engine(sql);
              const pRes = await pair.postgres(sql);
              expect(mRes.error).toBe(pRes.error);
              if (mRes.error === undefined && pRes.error === undefined) {
                expect((mRes.rows as unknown[]).length).toBe((pRes.rows as unknown[]).length);
              }
            }
            await pair.run("DELETE FROM dst");
            if (limitKind === "past") {
              await pair.compare(
                `INSERT INTO dst SELECT id, 10 / z FROM j
                 WHERE id >= (SELECT min(id) FROM j) AND d->>'a' IS NOT NULL
                 LIMIT ${String(limit)}`,
              );
              await pair.compare("SELECT count(*) FROM dst");
            }
          } else if (kind === "sequence_retry") {
            reach.reach("sequence retry with downstream error");
            const sql = `SELECT id, a FROM (
              SELECT id, z, nextval('s_c1') AS seq, d->>'a' AS a FROM j
            ) sub WHERE 10 / z > 0 LIMIT ${String(limit)}`;
            const pRes = await pair.postgres(sql);
            let mError: string | undefined;
            let mCount = 0;
            try {
              const res = await seqDb.execute(sql);
              mCount = res.rowCount;
            } catch (error) {
              mError = (error as { sqlState?: string }).sqlState;
              if (mError === undefined) throw error;
            }
            expect(mError).toBe(pRes.error);
            if (pRes.error === undefined) {
              expect(mCount).toBe((pRes.rows as unknown[]).length);
            }
          } else if (kind === "nextval_json") {
            reach.reach("volatile nextval with JSON");
            const lim = Math.min(30, limit);
            const sql = `SELECT id, nextval('s_c2') AS n, d->>'a' AS a, d->'o'->>'k' AS k
              FROM j WHERE d->>'a' IS NOT NULL AND id <= ${String(lim)} ORDER BY id`;
            const pRes = await pair.postgres(sql);
            expect(pRes.error).toBeUndefined();
            const mRes = await seqDb.execute<{
              id: number;
              n: number | bigint;
              a: string;
              k: string;
            }>(sql);
            expect(mRes.rows().map((r) => [String(r.id), String(r.n), r.a, r.k])).toEqual(
              pRes.rows,
            );
            const pCur = await pair.postgres("SELECT currval('s_c2')");
            const mCur = await seqDb.execute<{ currval: number | bigint }>(
              "SELECT currval('s_c2')",
            );
            expect([[String(mCur.rows()[0]?.currval)]]).toEqual(pCur.rows);
          } else {
            reach.reach("concurrent suspending queries");
            const q1 = `SELECT id, d->>'a' AS a FROM j WHERE d->'o'->>'k' IS NOT NULL ORDER BY id LIMIT ${String(Math.min(25, limit))}`;
            const q2 = `SELECT id, 10 / z AS r FROM j WHERE d->>'a' IS NOT NULL ORDER BY id LIMIT 45`;
            const q3 = `SELECT count(*) AS c FROM j WHERE d->>'a' = 'v' || id AND d->'o'->>'k' = 'k' || id`;
            const [m1, m2, m3] = await Promise.all([
              pair.engine(q1),
              pair.engine(q2),
              pair.engine(q3),
            ]);
            const p1 = await pair.postgres(q1);
            const p2 = await pair.postgres(q2);
            const p3 = await pair.postgres(q3);
            expect(m1).toEqual(p1);
            expect(m2.error).toBe(p2.error);
            expect(m3).toEqual(p3);
          }
        });
      }),
      { seed, numRuns: 24 },
    );
  }
}, 120_000);

it("volatile random() and gen_random_uuid() are never re-evaluated on suspension replay and never mix selections", async () => {
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 128 * 1024 * 1024,
  });
  try {
    await db.execute("CREATE TABLE v (id INT PRIMARY KEY, d JSONB)");
    await db.execute(`
      INSERT INTO v
      SELECT
        i,
        ('{"a":"v' || i || '","o":{"k":"k' || i || '"},"p":"' || repeat('x', 300) || '"}')::jsonb
      FROM generate_series(1, 200) i
    `);

    const seeds = seedsFor("json-suspend-pglite", [0x51a7, 0x9b3e]);
    for (const seed of seeds) {
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom(1, 2, 3),
          fc.integer({ min: 1, max: 1_000_000 }),
          async (every, prngSeed) => {
            reach.beginHistory();
            // 1. WHERE random() < 0.5 AND d->>'a' = 'v' || id
            reach.reach("volatile random in WHERE before JSON");
            {
              const draws: number[] = [];
              const nextRand = makeSeededRandom(prngSeed);
              const spy = vi.spyOn(Math, "random").mockImplementation(() => {
                const value = nextRand();
                draws.push(value);
                return value;
              });
              try {
                const res = await withForcedYield(every, () =>
                  db.query<{ id: number }>(
                    `SELECT id FROM v WHERE random() < 0.5 AND d->>'a' = 'v' || id ORDER BY id`,
                  ),
                );
                const rows = res.rows();
                // Must call Math.random() exactly once per row (200), never re-running on replay.
                expect(draws.length).toBe(200);
                const expectedIds = draws
                  .map((val, idx) => (val < 0.5 ? idx + 1 : -1))
                  .filter((id) => id > 0);
                expect(rows.map((r) => r.id)).toEqual(expectedIds);
              } finally {
                spy.mockRestore();
              }
            }

            // 2. WHERE d->>'a' = 'v' || id AND random() < 0.5 AND d->'o'->>'k' = 'k' || id
            reach.reach("volatile random in WHERE between JSONs");
            {
              const draws: number[] = [];
              const nextRand = makeSeededRandom(prngSeed + 1);
              const spy = vi.spyOn(Math, "random").mockImplementation(() => {
                const value = nextRand();
                draws.push(value);
                return value;
              });
              try {
                const res = await withForcedYield(every, () =>
                  db.query<{ id: number }>(
                    `SELECT id FROM v
                     WHERE d->>'a' = 'v' || id AND random() < 0.5 AND d->'o'->>'k' = 'k' || id
                     ORDER BY id`,
                  ),
                );
                const rows = res.rows();
                expect(draws.length).toBe(200);
                const expectedIds = draws
                  .map((val, idx) => (val < 0.5 ? idx + 1 : -1))
                  .filter((id) => id > 0);
                expect(rows.map((r) => r.id)).toEqual(expectedIds);
              } finally {
                spy.mockRestore();
              }
            }

            // 3. CASE WHEN random() < 0.5 THEN d->>'a' ELSE d->'o'->>'k' END
            reach.reach("volatile random in CASE with two JSON branches");
            {
              const draws: number[] = [];
              const nextRand = makeSeededRandom(prngSeed + 2);
              const spy = vi.spyOn(Math, "random").mockImplementation(() => {
                const value = nextRand();
                draws.push(value);
                return value;
              });
              try {
                const res = await withForcedYield(every, () =>
                  db.query<{ id: number; picked: string }>(
                    `SELECT id, CASE WHEN random() < 0.5 THEN d->>'a' ELSE d->'o'->>'k' END AS picked
                     FROM v ORDER BY id`,
                  ),
                );
                const rows = res.rows();
                expect(draws.length).toBe(200);
                expect(rows.length).toBe(200);
                for (let i = 0; i < 200; i++) {
                  const row = rows[i];
                  const draw = draws[i];
                  if (row === undefined || draw === undefined) throw new Error("Missing row/draw");
                  const expected = draw < 0.5 ? `v${String(row.id)}` : `k${String(row.id)}`;
                  expect(row.picked).toBe(expected);
                }
              } finally {
                spy.mockRestore();
              }
            }

            // 4. random()::text || ':' || (d->>'a') — selection-independent expression with volatile + JSON
            {
              const draws: number[] = [];
              const nextRand = makeSeededRandom(prngSeed + 3);
              const spy = vi.spyOn(Math, "random").mockImplementation(() => {
                const value = nextRand();
                draws.push(value);
                return value;
              });
              try {
                const res = await withForcedYield(every, () =>
                  db.query<{ id: number; s: string }>(
                    `SELECT id, (random()::text || ':' || (d->>'a')) AS s FROM v ORDER BY id`,
                  ),
                );
                expect(draws.length).toBe(200);
                expect(res.rowCount).toBe(200);
              } finally {
                spy.mockRestore();
              }
            }

            // 5. gen_random_uuid() with JSON suspension
            reach.reach("volatile gen_random_uuid with JSON");
            {
              const res = await withForcedYield(every, () =>
                db.query<{ id: number; u: string; a: string }>(
                  `SELECT id, gen_random_uuid()::text AS u, d->>'a' AS a
                   FROM v WHERE d->'o'->>'k' IS NOT NULL ORDER BY id`,
                ),
              );
              const rows = res.rows();
              expect(rows.length).toBe(200);
              const unique = new Set(rows.map((r) => r.u));
              expect(unique.size).toBe(200);
              for (const r of rows) expect(r.a).toBe(`v${String(r.id)}`);
            }

            // 6. R5 mutant (filter retry uses a new epoch):
            //    random() < 0.5 AND d->>'a' = 'v' || id AND id >= (SELECT min(id) FROM v)
            //    suspends on d->>'a', then hits DeferredInitPlanError on the scalar subquery;
            //    FilterOperator retries via host.continueAsync() in the SAME epoch so Math.random()
            //    still runs exactly once per row (200 draws, never 400).
            {
              const draws: number[] = [];
              const nextRand = makeSeededRandom(prngSeed + 4);
              const spy = vi.spyOn(Math, "random").mockImplementation(() => {
                const value = nextRand();
                draws.push(value);
                return value;
              });
              try {
                const res = await withForcedYield(every, () =>
                  db.query<{ id: number }>(
                    `SELECT id FROM v
                     WHERE random() < 0.5
                       AND CASE WHEN d->>'a' = 'v' || id THEN id >= (SELECT min(id) FROM v) ELSE false END
                     ORDER BY id`,
                  ),
                );
                const rows = res.rows();
                expect(
                  draws.length,
                  "filter init-plan retry after suspension must reuse the same volatile epoch",
                ).toBe(200);
                const expectedIds = draws
                  .map((val, idx) => (val < 0.5 ? idx + 1 : -1))
                  .filter((id) => id > 0);
                expect(rows.map((r) => r.id)).toEqual(expectedIds);
              } finally {
                spy.mockRestore();
              }
            }
          },
        ),
        { seed, numRuns: 3 },
      );
    }

    // 5. Aborting a suspending query releases cleanly and subsequent queries succeed.
    reach.beginHistory();
    reach.reach("aborted suspending query");
    {
      const ac = new AbortController();
      const restoreYield = installForcedRowYield(1);
      try {
        const promise = db.query(
          `SELECT id, d->>'a' AS a, d->'o'->>'k' AS k FROM v WHERE d->>'a' IS NOT NULL`,
          [],
          { signal: ac.signal },
        );
        ac.abort();
        await expect(promise).rejects.toThrow();
      } finally {
        restoreYield();
      }
      const after = await db.query<{ c: number | bigint }>(`SELECT count(*) AS c FROM v`);
      expect(Number(after.rows()[0]?.c)).toBe(200);
    }
  } finally {
    await db.close();
  }
}, 120_000);

it("RowExpressionHost invalidates cached node output when the same node is evaluated on a different selection in the same epoch", () => {
  const arena = new OutputArena(
    {
      allocate: () => true,
      free: () => undefined,
    },
    16,
  );
  const host: RowExpressionHost = ensureRowExpressionHost(arena);
  const out = arena.flat({ kind: "int32", bits: 32 });
  const values = (out.vector.data as { values: Int32Array }).values;
  let calls = 0;
  const node: SlicedEvalNode = {
    // eslint-disable-next-line require-yield -- synchronous test kernel
    *run(batch: Batch, rows: Selection | null) {
      calls++;
      values.fill(-1);
      if (rows === null) {
        for (let i = 0; i < batch.length; i++) values[i] = i * 10 + calls;
      } else {
        for (let k = 0; k < rows.count; k++) {
          const i = rows.rows[k] ?? 0;
          values[i] = i * 10 + calls;
        }
      }
      out.vector.length = batch.length;
      out.vector.validity = null;
      return out.vector;
    },
    reset() {
      values.fill(-1);
    },
    discard() {
      values.fill(-1);
    },
  };
  host.memory(node);
  const batch: Batch = { length: 4, columns: [], selection: null };
  const selA: Selection = { rows: new Uint16Array([0, 2]), count: 2 };
  const selB: Selection = { rows: new Uint16Array([1, 3]), count: 2 };

  const previous = host.beginSuspendable();
  try {
    const v1 = host.evaluate(node, batch, selA) as FlatVector;
    expect((v1.data as { values: Int32Array }).values[0]).toBe(1);
    expect((v1.data as { values: Int32Array }).values[2]).toBe(21);
    // Same selection hits cache (no second call).
    host.evaluate(node, batch, { rows: new Uint16Array([0, 2]), count: 2 });
    expect(calls).toBe(1);
    // Different selection in the same epoch MUST recompute rather than returning selA's slots.
    const v2 = host.evaluate(node, batch, selB) as FlatVector;
    expect(calls).toBe(2);
    expect((v2.data as { values: Int32Array }).values[1]).toBe(12);
    expect((v2.data as { values: Int32Array }).values[3]).toBe(32);

    // R5 mutant (random() memo ignores the selection):
    // Evaluating the same compiled random() / gen_random_uuid() kernel on a different selection
    // within the same volatile epoch must recompute rather than returning stale slots.
    const compiledRandom = compileExpr(
      { op: "call", fn: "random", args: [], type: { kind: "float64" } },
      { arena, input: [], params: { slots: [] } },
    );
    const compiledUuid = compileExpr(
      { op: "call", fn: "gen_random_uuid", args: [], type: { kind: "uuid" } },
      { arena, input: [], params: { slots: [] } },
    );
    let drawIdx = 0;
    const seqDraws = [0.11, 0.22, 0.33, 0.44];
    const randSpy = vi.spyOn(Math, "random").mockImplementation(() => seqDraws[drawIdx++] ?? 0.99);
    try {
      const r1 = compiledRandom.evaluate(batch, selA) as FlatVector;
      const rVals = (r1.data as { values: Float64Array }).values;
      expect(drawIdx).toBe(2);
      expect(rVals[0]).toBeCloseTo(0.11);
      expect(rVals[2]).toBeCloseTo(0.22);
      // Same selection hits memo (no extra draws).
      compiledRandom.evaluate(batch, { rows: new Uint16Array([0, 2]), count: 2 });
      expect(drawIdx).toBe(2);
      // Different selection MUST miss memo and populate slots 1 and 3.
      const r2 = compiledRandom.evaluate(batch, selB) as FlatVector;
      const r2Vals = (r2.data as { values: Float64Array }).values;
      expect(drawIdx).toBe(4);
      expect(r2Vals[1]).toBeCloseTo(0.33);
      expect(r2Vals[3]).toBeCloseTo(0.44);
    } finally {
      randSpy.mockRestore();
    }

    const u1 = compiledUuid.evaluate(batch, selA) as FlatVector;
    const uBytes = (u1.data as { bytes: Uint8Array }).bytes;
    const slotHex = (slot: number) =>
      Array.from(uBytes.subarray(slot * 16, slot * 16 + 16))
        .map((b) => b.toString(16).padStart(2, "0"))
        .join("");
    const u0Before = slotHex(0);
    // Same selection hits memo.
    compiledUuid.evaluate(batch, { rows: new Uint16Array([0, 2]), count: 2 });
    expect(slotHex(0)).toBe(u0Before);
    // Different selection MUST miss memo and write non-zero UUID v4 bytes into slots 1 and 3.
    compiledUuid.evaluate(batch, selB);
    expect(slotHex(1)).not.toBe("0".repeat(32));
    expect(slotHex(3)).not.toBe("0".repeat(32));
    expect((uBytes[16 + 6] ?? 0) & 0xf0).toBe(0x40);
  } finally {
    host.endSuspendable(previous);
  }
});

it("reaches every declared JSON suspension state", () => {
  reach.assertReached();
});
