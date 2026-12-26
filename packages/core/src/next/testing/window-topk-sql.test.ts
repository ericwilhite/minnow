import type { Rel, ScalarExpr } from "../ir/ir.js";
import { BIG, vectorOf } from "../exec/join-fixtures.js";
/** Compiler recognition must preserve the complete ordered SQL result against PostgreSQL. */
import { PGlite } from "@electric-sql/pglite";
import { beforeAll, afterAll, it, expect, vi } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { createReach, WINDOW_TOPK_SQL_REACH } from "../../testing/reach.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import { rankingBounds } from "../exec/window-topk-plan.js";
import { WindowOperator } from "../exec/window.js";
import { ColumnStore } from "../exec/column-store.js";
import { GroupedRows, GroupedTopK } from "../exec/window-sort.js";
import { Slice } from "../exec/slices.js";
import { createExecutor } from "../exec/create.js";
import { Governor } from "../memory/governor.js";
import { taskClock } from "../task.js";
const reach = createReach("bounded ranking SQL", WINDOW_TOPK_SQL_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
function scalar(v: unknown): string {
  if (v === null) return "NULL";
  if (Object.is(v, -0)) return "-0";
  if (
    typeof v === "number" ||
    typeof v === "string" ||
    typeof v === "bigint" ||
    typeof v === "boolean" ||
    v === undefined
  )
    return String(v);
  throw new TypeError("expected scalar SQL value");
}
const canon = (rows: ReadonlyArray<readonly unknown[]>) => rows.map((row) => row.map(scalar));
for (const seed of seedsFor("next-window-topk-sql", [0xb720, 0xb721]))
  it(`rank bounds execute the original SQL (${String(seed)})`, async () => {
    const random = mulberry32(seed),
      core = await new StorageCore(64).open();
    try {
      await core.execute("CREATE TABLE wt(p text,k float8,id int)");
      await pg.exec("DROP TABLE IF EXISTS wt;CREATE TABLE wt(p text,k float8,id int)");
      const data = Array.from({ length: 23 }, (_, id) => ({
        p: id % 4 === 0 ? null : `p${String(id % 3)}`,
        k: id % 7 === 0 ? NaN : id % 5 === 0 ? Infinity : id % 11 === 0 ? -Infinity : id % 4,
        id,
      }));
      await core.writeBatch("insertBatch", "wt", data);
      const params: unknown[] = [];
      await pg.query(
        `INSERT INTO wt VALUES ${data
          .map(
            (row) =>
              `(${[row.p, row.k, row.id]
                .map((v) => {
                  params.push(v);
                  return "$" + String(params.length);
                })
                .join(",")})`,
          )
          .join(",")}`,
        params,
      );
      for (const fn of ["rank", "row_number", "dense_rank"] as const)
        for (const frame of ["", " ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"])
          for (const empty of [false, true]) {
            reach.beginHistory();
            const k = 2 + Math.floor(random() * 4),
              desc = random() < 0.5;
            const reverse = empty,
              strict = fn === "row_number";
            const predicate = reverse
              ? `${String(k)} ${strict ? ">" : ">="} r`
              : `r ${strict ? "<" : "<="} ${String(k)}`;
            const sql = `SELECT p,k,id,r FROM (SELECT p,k,id,${fn}() OVER(PARTITION BY p ORDER BY k ${desc ? "DESC" : "ASC"} NULLS LAST${fn === "row_number" ? ",id" : ""}${frame}) r FROM wt ${empty ? "WHERE false" : ""}) t WHERE ${predicate} ORDER BY p NULLS LAST,r,id`;
            const expected = (await pg.query(sql, [], { rowMode: "array" })).rows;
            const bounds = rankingBounds(core.prepare(sql).plan.root);
            // PostgreSQL windowfuncs.c SupportRequestOptimizeWindowClause ignores rank frames;
            // lower/windows.ts canonicalizes them to null before this optimization.
            expect(bounds.size).toBe(1);
            const finish = Object.getOwnPropertyDescriptor(WindowOperator.prototype, "finish")
              ?.value as WindowOperator["finish"];
            for (const enabled of [false, true]) {
              let observed: number | undefined;
              const spy = vi.spyOn(WindowOperator.prototype, "finish").mockImplementation(function (
                this: WindowOperator,
              ) {
                observed = this.spec.topK;
                return finish.call(this);
              });
              const executor = createExecutor({ windowTopK: enabled });
              core.executor.prepare = executor.prepare.bind(executor);
              try {
                const result = await core.execute(sql);
                if (!("batches" in result)) throw new Error("not query");
                expect(canon(oracleRows(result).map((row) => Object.values(row)))).toEqual(
                  canon(expected as unknown[][]),
                );
                expect(observed).toBe(enabled ? k - (strict ? 1 : 0) : undefined);
              } finally {
                spy.mockRestore();
              }
              if (!enabled) reach.reach("unbounded control");
            }
            reach.reach(fn);
            reach.reach("aliases");
            reach.reach("ordered PG rows");
            if (frame) reach.reach("rank frame canonicalization");
            if (empty) {
              reach.reach("empty");
              reach.reach("reverse comparison");
            }
            if (strict) reach.reach("strict bound");
          }
      // Equality bounds (r = k and k = r) over row_number, rank, and dense_rank, including
      // ties, NULLs, empty input, LIMIT, and non-positive constants (r = 0).
      for (const fn of ["row_number", "rank", "dense_rank"] as const)
        for (const [k, reversed, empty] of [
          [1, false, false],
          [2, true, false],
          [1, false, true],
        ] as const) {
          reach.beginHistory();
          const desc = random() < 0.5;
          const predicate = reversed ? `${String(k)} = r` : `r = ${String(k)}`;
          const sql = `SELECT p,k,id,r FROM (SELECT p,k,id,${fn}() OVER(PARTITION BY p ORDER BY k ${desc ? "DESC" : "ASC"} NULLS LAST${fn === "row_number" ? ",id" : ""}) r FROM wt ${empty ? "WHERE false" : ""}) t WHERE ${predicate} ORDER BY p NULLS LAST,r,id LIMIT 10`;
          const expected = (await pg.query(sql, [], { rowMode: "array" })).rows;
          const bounds = rankingBounds(core.prepare(sql).plan.root);
          expect(bounds.size).toBe(1);
          const finish = Object.getOwnPropertyDescriptor(WindowOperator.prototype, "finish")
            ?.value as WindowOperator["finish"];
          for (const enabled of [false, true]) {
            let observed: number | undefined;
            const spy = vi.spyOn(WindowOperator.prototype, "finish").mockImplementation(function (
              this: WindowOperator,
            ) {
              observed = this.spec.topK;
              return finish.call(this);
            });
            const executor = createExecutor({ windowTopK: enabled });
            core.executor.prepare = executor.prepare.bind(executor);
            try {
              const result = await core.execute(sql);
              if (!("batches" in result)) throw new Error("not query");
              expect(canon(oracleRows(result).map((row) => Object.values(row)))).toEqual(
                canon(expected as unknown[][]),
              );
              expect(observed).toBe(enabled ? k : undefined);
            } finally {
              spy.mockRestore();
            }
          }
          reach.reach(reversed ? "reverse equality bound" : "equality bound");
        }
      {
        reach.beginHistory();
        const zeroSql =
          "SELECT p,k,id,r FROM (SELECT p,k,id,row_number() OVER(PARTITION BY p ORDER BY k,id) r FROM wt) t WHERE r = 0";
        expect(rankingBounds(core.prepare(zeroSql).plan.root).size).toBe(0);
        const zeroRes = await core.execute(zeroSql);
        if (!("batches" in zeroRes)) throw new Error("not query");
        expect(oracleRows(zeroRes)).toEqual([]);
        reach.reach("non-positive equality guard");
      }
      // Parameterized equality and range bounds (also covers auto-parameterized `WHERE rn = 1`).
      for (const [paramVal, expectedTopK] of [
        [1, 1],
        [2, 2],
        [0, undefined],
        [null, undefined],
      ] as const) {
        reach.beginHistory();
        const sql =
          "SELECT p,k,id,r FROM (SELECT p,k,id,row_number() OVER(PARTITION BY p ORDER BY k DESC NULLS LAST,id) r FROM wt) t WHERE r = $1 ORDER BY p NULLS LAST,r,id";
        const expected = (await pg.query(sql, [paramVal], { rowMode: "array" })).rows;
        const prepared = core.prepare(sql);
        expect(rankingBounds(prepared.plan.root, prepared.plan.placeholderCount).size).toBe(1);
        const finish = Object.getOwnPropertyDescriptor(WindowOperator.prototype, "finish")
          ?.value as WindowOperator["finish"];
        let observed: number | undefined;
        const spy = vi.spyOn(WindowOperator.prototype, "finish").mockImplementation(function (
          this: WindowOperator,
        ) {
          observed = this.spec.topK;
          return finish.call(this);
        });
        const executor = createExecutor({ windowTopK: true });
        core.executor.prepare = executor.prepare.bind(executor);
        try {
          const result = await core.execute(sql, [paramVal]);
          if (!("batches" in result)) throw new Error("not query");
          expect(canon(oracleRows(result).map((row) => Object.values(row)))).toEqual(
            canon(expected as unknown[][]),
          );
          expect(observed).toBe(expectedTopK);
        } finally {
          spy.mockRestore();
        }
        reach.reach("parameterized equality bound");
      }
      // The SQL optimizer may relocate computed SELECT expressions, and lowering may
      // split clauses. Exercise the conservative physical-IR guards themselves too.
      let window: Extract<Rel, { op: "window" }> | undefined;
      const locate = (rel: Rel): void => {
        if (rel.op === "window") window = rel;
        if ("input" in rel) locate(rel.input);
      };
      locate(
        core.prepare("SELECT p,k,id,rank() OVER(PARTITION BY p ORDER BY k) r FROM wt").plan.root,
      );
      if (window === undefined) throw new Error("missing window");
      const w: Extract<Rel, { op: "window" }> = window;
      for (const state of ["computed guard", "multiple functions", "shared consumer"] as const) {
        reach.beginHistory();
        const exprs: ScalarExpr[] = w.output.map((column, index) => ({
          op: "column",
          index,
          type: column.type,
        }));
        if (state === "computed guard") {
          const first = exprs[0];
          if (first === undefined) throw new Error("missing field");
          exprs[0] = { op: "cast", input: first, type: first.type };
        }
        const child: Rel =
          state === "multiple functions"
            ? {
                ...w,
                functions: [...w.functions, { fn: "row_number", args: [], frame: null, type: BIG }],
                output: [...w.output, { name: "extra", type: BIG, nullable: false }],
              }
            : w;
        const project: Rel = { op: "project", id: 99991, input: child, exprs, output: w.output };
        const literal = vectorOf(BIG, [2 + (seed % 3)]);
        if (literal.form !== "flat") throw new Error("expected flat literal");
        const filter: Rel = {
          op: "filter",
          id: 99992,
          input: project,
          output: project.output,
          predicate: {
            op: "compare",
            cmp: "<=",
            left: { op: "column", index: w.input.output.length, type: BIG },
            right: { op: "literal", type: BIG, value: literal },
            collation: null,
            type: { kind: "bool" },
          },
        };
        const root: Rel =
          state === "shared consumer"
            ? {
                op: "setOp",
                kind: "union",
                all: true,
                id: 99993,
                inputs: [filter, w],
                output: w.output,
              }
            : filter;
        expect(rankingBounds(root).size).toBe(0);
        reach.reach(state);
      }
    } finally {
      await core.close();
    }
  }, 60000);

it("uses GroupedRows partition slicing and batched GroupTopK emission past TOP_K_FAST_MAX", async () => {
  const core = await new StorageCore().open();
  try {
    await pg.exec("DROP TABLE IF EXISTS wlarge");
    const both = async (sql: string) => {
      await pg.exec(sql);
      await core.execute(sql);
    };
    await both("CREATE TABLE wlarge (id INT PRIMARY KEY, p INT, k INT, j JSONB, v INT NOT NULL)");
    // 400 rows across 4 partitions (including NULL partition) with heavy ties on k and j.
    await both(
      "INSERT INTO wlarge SELECT id, CASE WHEN id % 4 = 0 THEN NULL ELSE id % 4 END, CASE WHEN id % 19 = 0 THEN NULL ELSE (id % 35) END, CASE WHEN id % 17 = 0 THEN NULL ELSE ('{\"n\":' || (id % 25) || '}')::jsonb END, (id * 13) % 97 FROM generate_series(1, 400) AS s(id)",
    );
    const same = async (sql: string, params: readonly number[] = [], governor?: Governor) => {
      const expected = (await pg.query<Record<string, unknown>>(sql, [...params])).rows.map((r) =>
        Object.values(r),
      );
      const actual = await core.execute(sql, params, undefined, governor);
      if (!("batches" in actual)) throw new Error("Expected rows");
      expect(canon(oracleRows(actual).map((r) => Object.values(r))), sql).toEqual(canon(expected));
      return core.lastProfile?.operators.find((o) => o.op === "window");
    };
    // GroupedRows path (k = 20, 65 > TOP_K_FAST_MAX = 16) slices partitions and matches PGlite.
    for (const fn of ["row_number", "rank", "dense_rank"] as const) {
      for (const pred of ["r <= 20", "r = 20", "r <= 65", "r = 65", "r = $1", "r <= $1"] as const) {
        const params = pred.includes("$1") ? [25] : [];
        const sql = `SELECT id, p, k, r FROM (SELECT id, p, k, ${fn}() OVER (PARTITION BY p ORDER BY k NULLS LAST, id) AS r FROM wlarge) s WHERE ${pred} ORDER BY p NULLS LAST, r, id`;
        const win = await same(sql, params);
        // For row_number with k=20 across 4 partitions (100 rows each), at most 80 rows leave window.
        if (fn === "row_number" && (pred === "r <= 20" || pred === "r = 20")) {
          expect(win?.rowsOut, sql).toBeLessThanOrEqual(80);
        }
      }
      // Ties at the exact rank=20 boundary (ORDER BY k alone, many ties on k).
      // row_number breaks ties arbitrarily, so check (p, k, r); rank/dense_rank are deterministic on id.
      const tieSql =
        fn === "row_number"
          ? `SELECT p, k, r FROM (SELECT p, k, ${fn}() OVER (PARTITION BY p ORDER BY k NULLS LAST) AS r FROM wlarge) s WHERE r <= 20 ORDER BY p NULLS LAST, r, k NULLS LAST`
          : `SELECT id, p, k, r FROM (SELECT id, p, k, ${fn}() OVER (PARTITION BY p ORDER BY k NULLS LAST) AS r FROM wlarge) s WHERE r <= 20 ORDER BY p NULLS LAST, r, id`;
      await same(tieSql);
    }
    // JSONB ORDER BY is not groupedSortable -> exercises GroupTopKOperator.#memoryJob batched emission with ties.
    for (const fn of ["row_number", "rank"] as const) {
      for (const bound of [30, 200]) {
        const sql =
          fn === "row_number"
            ? `SELECT p, j::text, r FROM (SELECT p, j, ${fn}() OVER (PARTITION BY p ORDER BY j NULLS LAST) AS r FROM wlarge) s WHERE r <= ${String(bound)} ORDER BY p NULLS LAST, r`
            : `SELECT id, p, r FROM (SELECT id, p, ${fn}() OVER (PARTITION BY p ORDER BY j NULLS LAST) AS r FROM wlarge) s WHERE r <= ${String(bound)} ORDER BY p NULLS LAST, r, id`;
        if (fn === "row_number" && bound === 200) {
          const appendSpy = vi.spyOn(ColumnStore.prototype, "appendFrom");
          try {
            const win = await same(sql);
            // Batched contiguous-run emission coalesces runs instead of calling emitJob once per row
            // (kills q2-memjob-per-row-again: 4 runs vs ~400 per-row calls).
            expect(appendSpy.mock.calls.length, sql).toBeLessThan((win?.rowsOut ?? 0) / 8);
          } finally {
            appendSpy.mockRestore();
          }
        } else {
          await same(sql);
        }
        if (bound === 30) await same(sql, [], new Governor(12 << 20));
      }
    }
    // Empty input.
    await both("DELETE FROM wlarge");
    await same(
      "SELECT id, r FROM (SELECT id, row_number() OVER (PARTITION BY p ORDER BY k, id) AS r FROM wlarge) s WHERE r = 20",
    );
  } finally {
    await core.close();
    await pg.exec("DROP TABLE IF EXISTS wlarge");
  }
}, 60_000);

it("adapts bounded top-K path to groups * k, cuts dense_rank, and ramps/stops grouped ranking under LIMIT", async () => {
  const core = await new StorageCore().open();
  try {
    const both = async (sql: string) => {
      await pg.exec(sql);
      await core.execute(sql);
    };
    await both("DROP TABLE IF EXISTS ws1");
    await both(
      "CREATE TABLE ws1 (id INT PRIMARY KEY, p4 INT NOT NULL, p1k INT NOT NULL, v INT NOT NULL, w TEXT NOT NULL)",
    );
    await both(
      "INSERT INTO ws1 SELECT i, i % 4, i % 1000, (i * 104729) % 1000003, 'payload-' || i::text FROM generate_series(1, 20000) AS s(i)",
    );
    const same = async (sql: string, governor?: Governor) => {
      const expected = (await pg.query<Record<string, unknown>>(sql)).rows.map((r) =>
        Object.values(r),
      );
      const actual = await core.execute(sql, [], undefined, governor);
      if (!("batches" in actual)) throw new Error("Expected rows");
      expect(canon(oracleRows(actual).map((r) => Object.values(r))), sql).toEqual(canon(expected));
      return core.lastProfile?.operators.find((o) => o.op === "window");
    };

    // Few groups (4) x k=17, 64, 100 stay in streaming GroupedTopK (zero spill, zero GroupedRows sort, tight cap).
    for (const k of [17, 64, 100]) {
      const sortSpy = vi.spyOn(GroupedRows.prototype, "sortJob");
      try {
        const sql = `SELECT id, p4, r FROM (SELECT id, p4, v, w, row_number() OVER (PARTITION BY p4 ORDER BY v, id) AS r FROM ws1) s WHERE r <= ${String(k)} ORDER BY p4, r, id`;
        const win = await same(sql, new Governor(16 << 20));
        expect(win?.spilledBytes, sql).toBe(0);
        expect(win?.rowsOut, sql).toBe(4 * k);
        expect(sortSpy, `${sql} should stay in streaming GroupedTopK`).not.toHaveBeenCalled();
      } finally {
        sortSpy.mockRestore();
      }
    }

    // Many groups (1,000) x k=64 (> TOP_K_GROUP_BUDGET) switches early to GroupedRows and still matches PGlite.
    {
      const sortSpy = vi.spyOn(GroupedRows.prototype, "sortJob");
      try {
        const manySql =
          "SELECT count(*)::int AS c, sum(r)::bigint AS s FROM (SELECT id, p1k, v, row_number() OVER (PARTITION BY p1k ORDER BY v, id) AS r FROM ws1) s WHERE r <= 64";
        const manyWin = await same(manySql);
        expect(manyWin?.rowsOut, manySql).toBe(20_000);
        expect(sortSpy, `${manySql} should switch early to GroupedRows`).toHaveBeenCalledTimes(1);
      } finally {
        sortSpy.mockRestore();
      }
    }

    // GroupedRows dense_rank cuts past k (k=1050 > TOP_K_FAST_MAX) and yields cooperatively during emission
    // (kills q2-dense-rank-no-cut and q2-emit-never-yields).
    const denseSql =
      "SELECT count(*)::int AS c FROM (SELECT id, dense_rank() OVER (PARTITION BY p4 ORDER BY id) AS r FROM ws1) s WHERE r <= 1050";
    {
      let ticks = 0;
      const tickSpy = vi.spyOn(Slice.prototype, "tick").mockImplementation(() => {
        ticks++;
        return true;
      });
      const beforeEpoch = taskClock.epoch;
      try {
        const denseWin = await same(denseSql);
        expect(denseWin?.rowsOut, denseSql).toBe(4 * 1050);
        expect(ticks, "emitGroupedRanking must tick slice").toBeGreaterThanOrEqual(10);
        expect(
          taskClock.epoch - beforeEpoch,
          "emitGroupedRanking must yield",
        ).toBeGreaterThanOrEqual(10);
      } finally {
        tickSpy.mockRestore();
      }
    }

    // When GroupedRows.sortJob() is refused during finish(), fallback to GroupTopKOperator must still
    // close the evaluator and release all governor memory (kills q2-fallback-keeps-evaluator-open).
    {
      const gov = new Governor(64 << 20);
      // eslint-disable-next-line require-yield -- simulates immediate memory refusal in sortJob
      const sortSpy = vi.spyOn(GroupedRows.prototype, "sortJob").mockImplementation(function* () {
        return null;
      });
      try {
        await same(denseSql, gov);
      } finally {
        sortSpy.mockRestore();
      }
      expect(gov.usedBytes, "evaluator grant must be closed after finish-time fallback").toBe(0);
    }

    // GroupedRows ranking emission ramps from 1 and honors downstream LIMIT stop promptly.
    const limitSql =
      "SELECT id, r FROM (SELECT id, p1k, row_number() OVER (PARTITION BY p1k ORDER BY v, id) AS r FROM ws1) s WHERE r <= 64 LIMIT 1";
    const limitRes = await core.execute(limitSql);
    if (!("batches" in limitRes)) throw new Error("Expected rows");
    expect(oracleRows(limitRes)).toHaveLength(1);
    const limitWin = core.lastProfile?.operators.find((o) => o.op === "window");
    expect(limitWin?.rowsOut ?? Infinity, limitSql).toBeLessThanOrEqual(4);
  } finally {
    await core.close();
    await pg.exec("DROP TABLE IF EXISTS ws1");
  }
}, 60_000);

it("keeps bounded top-K memory proportional to groups*k, returns from GroupedRows, preserves skipped partition handover, and spills exact k rows", async () => {
  const core = await new StorageCore().open();
  try {
    const both = async (sql: string) => {
      await pg.exec(sql);
      await core.execute(sql);
    };
    await both("DROP TABLE IF EXISTS wr3");
    await both(
      "CREATE TABLE wr3 (id INT PRIMARY KEY, p1k INT NOT NULL, p2k INT NOT NULL, p4200 INT NOT NULL, pt TEXT, v INT NOT NULL)",
    );
    // 70,000 rows: large enough that groups*k (4200*1, 1000*17, 2000*16) is well below the input,
    // and large enough to trigger the 65,536-row GroupedRows -> GroupedTopK return path.
    await both(
      "INSERT INTO wr3 SELECT i, i % 1000, i % 2000, i % 4200, CASE WHEN i % 1000 = 0 THEN NULL ELSE 'grp-' || (i % 1000)::text END, ((i::bigint * 104729) % 1000003)::int FROM generate_series(1, 70000) AS s(i)",
    );

    const same = async (sql: string, governor?: Governor) => {
      const expected = (await pg.query<Record<string, unknown>>(sql)).rows.map((r) =>
        Object.values(r),
      );
      const actual = await core.execute(sql, [], undefined, governor);
      if (!("batches" in actual)) throw new Error("Expected rows");
      expect(canon(oracleRows(actual).map((r) => Object.values(r))), sql).toEqual(canon(expected));
      return core.lastProfile?.operators.find((o) => o.op === "window");
    };

    // 1. Pin live row counts and bytes on large-group bounded top-K shapes:
    //    4,200 groups x k=1 and 1,000 groups x k=17 must NEVER switch to GroupedRows or buffer
    //    the 70,000-row input; liveRows stays <= groups * k + one batch (inline k <= 256) or
    //    <= 1.5 * groups * k + one batch (buffered k > 256 with per-group tail <= k/2).
    for (const [col, groups, k] of [
      ["p4200", 4200, 1],
      ["p1k", 1000, 17],
    ] as const) {
      let maxLive = 0;
      const origAdd = Object.getOwnPropertyDescriptor(GroupedTopK.prototype, "add")
        ?.value as GroupedTopK["add"];
      const addSpy = vi.spyOn(GroupedTopK.prototype, "add").mockImplementation(function (
        this: GroupedTopK,
        batch,
      ) {
        const ok = origAdd.call(this, batch);
        if (this.liveRows > maxLive) maxLive = this.liveRows;
        return ok;
      });
      const groupedAddSpy = vi.spyOn(GroupedRows.prototype, "add");
      const sortSpy = vi.spyOn(GroupedRows.prototype, "sortJob");
      const gov = new Governor(64 << 20);
      try {
        const sql = `SELECT count(*)::int AS c, sum(id)::bigint AS sid, sum(r)::bigint AS sr FROM (SELECT id, ${col}, v, row_number() OVER (PARTITION BY ${col} ORDER BY v, id) AS r FROM wr3) s WHERE r <= ${String(k)}`;
        const win = await same(sql, gov);
        expect(
          groupedAddSpy,
          `${sql} must stay in GroupedTopK and never enter GroupedRows`,
        ).not.toHaveBeenCalled();
        expect(sortSpy, `${sql} must not switch to GroupedRows`).not.toHaveBeenCalled();
        const liveBound = k <= 16 ? groups * k + 2048 : Math.ceil(groups * k * 1.5) + 2048;
        expect(maxLive, `${sql} retained rows must stay bounded by groups*k`).toBeLessThanOrEqual(
          liveBound,
        );
        expect(maxLive, `${sql} must not buffer whole 70k input`).toBeLessThan(35_000);
        expect(win?.spilledBytes ?? 0, sql).toBe(0);
        expect(gov.peakBytes, `${sql} peak bytes must stay bounded`).toBeLessThan(20 << 20);
      } finally {
        addSpy.mockRestore();
        groupedAddSpy.mockRestore();
        sortSpy.mockRestore();
      }
    }

    // 2. Way-back return from GroupedRows to GroupedTopK when table row count is unknown:
    //    `WHERE id > 0` hides the scan row count, so at 32,768 rows (2,000 groups x k=16 = 32,000)
    //    the first phase hands off to GroupedRows; at 65,536 rows `groups * k * 2 <= rows`
    //    triggers #switchGroupedToTopK() and returns to bounded GroupedTopK before finish().
    {
      let groupedAdds = 0;
      const origGroupedAdd = Object.getOwnPropertyDescriptor(GroupedRows.prototype, "add")
        ?.value as GroupedRows["add"];
      const groupedAddSpy = vi.spyOn(GroupedRows.prototype, "add").mockImplementation(function (
        this: GroupedRows,
        batch,
      ) {
        groupedAdds++;
        return origGroupedAdd.call(this, batch);
      });
      const sortSpy = vi.spyOn(GroupedRows.prototype, "sortJob");
      const gov = new Governor(64 << 20);
      try {
        const sql =
          "SELECT count(*)::int AS c, sum(id)::bigint AS sid, sum(r)::bigint AS sr FROM (SELECT id, p2k, v, row_number() OVER (PARTITION BY p2k ORDER BY v, id) AS r FROM wr3 WHERE id > 0) s WHERE r <= 16";
        const win = await same(sql, gov);
        expect(groupedAdds, "filtered 2k*16 should hand off to GroupedRows first").toBeGreaterThan(
          0,
        );
        expect(
          sortSpy,
          "filtered 2k*16 must return to GroupedTopK at 65,536 rows instead of finishing in GroupedRows",
        ).not.toHaveBeenCalled();
        expect(win?.rowsOut, sql).toBe(32_000);
        expect(win?.spilledBytes ?? 0, sql).toBe(0);
      } finally {
        groupedAddSpy.mockRestore();
        sortSpy.mockRestore();
      }
    }

    // 3. Hand-over's partition column:
    //    A TEXT partition column (not referenced by window function args or ORDER BY) sets
    //    `skippedPartition = true` in GroupedTopK. When handing off to GroupedRows (1,000 groups
    //    x k=64 on 70k rows -> 64k * 3 >= 70k), #switchTopKToGrouped must reconstruct `pt`
    //    (including NULL partition) rather than emitting NULLs.
    {
      const sortSpy = vi.spyOn(GroupedRows.prototype, "sortJob");
      try {
        const sql =
          "SELECT pt, count(*)::int AS c, min(id) AS lo, max(id) AS hi FROM (SELECT id, pt, v, row_number() OVER (PARTITION BY pt ORDER BY v, id) AS r FROM wr3) s WHERE r <= 64 GROUP BY pt ORDER BY pt NULLS LAST LIMIT 15";
        await same(sql);
        expect(
          sortSpy,
          `${sql} must exercise GroupedTopK -> GroupedRows handover`,
        ).toHaveBeenCalledTimes(1);
      } finally {
        sortSpy.mockRestore();
      }
    }

    // 4. Spilled cut keeps all k winners (not k-1):
    //    Two partition columns route directly to GroupTopKOperator (not groupedSortable) in
    //    `keys` mode; selecting `w` keeps the 1.5 KB payload unpruned so it spills under a tight
    //    cap with strictly unique ascending keys (all k=5 winners per partition live in Run 1).
    await both("DROP TABLE IF EXISTS wspill");
    await both(
      "CREATE TABLE wspill (id INT PRIMARY KEY, p INT NOT NULL, p2 INT NOT NULL, v INT NOT NULL, w TEXT NOT NULL)",
    );
    await both(
      "INSERT INTO wspill SELECT i, CASE WHEN i <= 2500 THEN (i - 1) / 5 ELSE (i - 2501) % 500 END, 0, i, repeat('x', 4000) || i::text FROM generate_series(1, 4000) AS s(i)",
    );
    for (const fn of ["row_number", "rank"] as const) {
      const gov = new Governor(14 << 20);
      const sql =
        fn === "row_number"
          ? "SELECT id, p, length(w) AS lw, r FROM (SELECT id, p, p2, v, w, row_number() OVER (PARTITION BY p, p2 ORDER BY v, id) AS r FROM wspill) s WHERE r <= 5 ORDER BY p, r LIMIT 25"
          : "SELECT id, p, length(w) AS lw, r FROM (SELECT id, p, p2, v, w, rank() OVER (PARTITION BY p, p2 ORDER BY v) AS r FROM wspill) s WHERE r <= 5 ORDER BY p, r, id LIMIT 25";
      const win = await same(sql, gov);
      expect(
        win?.spilledBytes ?? 0,
        `${sql} must spill under 14 MB cap to exercise spilled cut`,
      ).toBeGreaterThan(0);
    }

    // 5. Refused chunk during return from GroupedRows must still reach sort:
    //    When #switchGroupedToTopK() drains GroupedRows chunks back into GroupedTopK and
    //    topK.add(raw) is refused mid-drain, the refused chunk `raw` must still reach `this.#sort`.
    {
      let groupedAdded = false;
      let refusedChunk = false;
      let topKAddsAfterGrouped = 0;
      const origGroupedAdd = Object.getOwnPropertyDescriptor(GroupedRows.prototype, "add")
        ?.value as GroupedRows["add"];
      const origTopKAdd = Object.getOwnPropertyDescriptor(GroupedTopK.prototype, "add")
        ?.value as GroupedTopK["add"];
      const gSpy = vi.spyOn(GroupedRows.prototype, "add").mockImplementation(function (
        this: GroupedRows,
        batch,
      ) {
        groupedAdded = true;
        return origGroupedAdd.call(this, batch);
      });
      const tkSpy = vi.spyOn(GroupedTopK.prototype, "add").mockImplementation(function (
        this: GroupedTopK,
        batch,
      ) {
        if (groupedAdded) {
          topKAddsAfterGrouped++;
          if (topKAddsAfterGrouped === 2) {
            refusedChunk = true;
            return false;
          }
        }
        return origTopKAdd.call(this, batch);
      });
      const gov = new Governor(64 << 20);
      try {
        const sql =
          "SELECT count(*)::int AS c, sum(id)::bigint AS sid, sum(r)::bigint AS sr FROM (SELECT id, p2k, v, row_number() OVER (PARTITION BY p2k ORDER BY v, id) AS r FROM wr3 WHERE id > 0) s WHERE r <= 16";
        await same(sql, gov);
        expect(refusedChunk, "must refuse a chunk inside #switchGroupedToTopK").toBe(true);
      } finally {
        gSpy.mockRestore();
        tkSpy.mockRestore();
      }
    }

    // 6. Triggering batch after return to GroupedTopK must not be dropped:
    //    When GroupedRows.add(batch) is refused while #canReturnToTopK(grouped, true) is true
    //    (groups * k * 4 <= grouped.rows * 3), #switchGroupedToTopK() succeeds and the triggering
    //    `batch` must be added to `this.#groupedTopK` rather than dropped.
    {
      let refusedOnReturn = false;
      const origGroupedAdd = Object.getOwnPropertyDescriptor(GroupedRows.prototype, "add")
        ?.value as GroupedRows["add"];
      const gSpy = vi.spyOn(GroupedRows.prototype, "add").mockImplementation(function (
        this: GroupedRows,
        batch,
      ) {
        if (!refusedOnReturn && this.rows >= 45_000) {
          refusedOnReturn = true;
          return false;
        }
        return origGroupedAdd.call(this, batch);
      });
      const gov = new Governor(64 << 20);
      try {
        const sql =
          "SELECT count(*)::int AS c, sum(id)::bigint AS sid, sum(r)::bigint AS sr FROM (SELECT id, p2k, v, row_number() OVER (PARTITION BY p2k ORDER BY v, id) AS r FROM wr3 WHERE id > 0) s WHERE r <= 16";
        await same(sql, gov);
        expect(refusedOnReturn, "must refuse GroupedRows.add when #canReturnToTopK holds").toBe(
          true,
        );
      } finally {
        gSpy.mockRestore();
      }
    }

    // 7. Spilled partition reconstruction must use each chunk's gid offset:
    //    A TEXT partition column (`pt`, skippedPartition = true) with >= 2 store chunks (> 2,048
    //    live rows) when #fallbackTopK() drains near the end of input must reconstruct chunk 1's
    //    partition strings from `gids` starting at `at = offsets[1] > 0`, not `0`.
    {
      let triggeredFallback = false;
      const origTopKAdd = Object.getOwnPropertyDescriptor(GroupedTopK.prototype, "add")
        ?.value as GroupedTopK["add"];
      const tkSpy = vi.spyOn(GroupedTopK.prototype, "add").mockImplementation(function (
        this: GroupedTopK,
        batch,
      ) {
        if (
          !triggeredFallback &&
          this.skippedPartition &&
          this.rowsIn >= 65_000 &&
          this.store.chunkCount >= 2
        ) {
          triggeredFallback = true;
          return false;
        }
        return origTopKAdd.call(this, batch);
      });
      const gov = new Governor(64 << 20);
      try {
        const sql =
          "SELECT pt, count(*)::int AS c, sum(id)::bigint AS sid FROM (SELECT id, pt, v, row_number() OVER (PARTITION BY pt ORDER BY v, id) AS r FROM wr3) s WHERE r <= 4 GROUP BY pt ORDER BY pt NULLS LAST LIMIT 50";
        await same(sql, gov);
        expect(
          triggeredFallback,
          "must trigger #fallbackTopK with skippedPartition and >= 2 chunks",
        ).toBe(true);
      } finally {
        tkSpy.mockRestore();
      }
    }

    // 8. Spilled per-group cut backoff + GroupedRows.releaseTracking keeps "keys" mode:
    //    Capture the real `WindowProfile` (including `sort.thresholdBytes`, `sort.mode`,
    //    `sort.spilledRuns`, and `groupedFallbacks`).
    const captureWindowProfile = async (
      sql: string,
      gov: Governor,
    ): Promise<WindowOperator["profile"]> => {
      let lastProfile: WindowOperator["profile"] | undefined;
      const desc = Object.getOwnPropertyDescriptor(WindowOperator.prototype, "profile") as
        { get?: (this: WindowOperator) => WindowOperator["profile"] } | undefined;
      const origGet = desc?.get;
      if (origGet === undefined) throw new Error("Missing WindowOperator.profile getter");
      const spy = vi.spyOn(WindowOperator.prototype, "profile", "get").mockImplementation(function (
        this: WindowOperator,
      ) {
        const p = origGet.call(this);
        lastProfile = p;
        return p;
      });
      try {
        await same(sql, gov);
        if (lastProfile === undefined) throw new Error("WindowOperator.profile was not read");
        return lastProfile;
      } finally {
        spy.mockRestore();
      }
    };
    //    (a) When spilled runs drop < 25% of rows (k = 4 on 5-row groups in run 0 of wspill:
    //    20% dropped, yet every group reaches inGroup === 4), `#spillRun` must skip
    //    `#setGroupThresholds` (thresholdBytes === 0) rather than charging thresholds per run.
    {
      const gov = new Governor(14 << 20);
      const sql =
        "SELECT count(*)::int AS c, sum(length(w))::bigint AS sw FROM (SELECT id, p, p2, v, w, row_number() OVER (PARTITION BY p, p2 ORDER BY v, id) AS r FROM wspill) s WHERE r <= 4";
      const wp = await captureWindowProfile(sql, gov);
      expect(wp.sort.runs, "must spill multiple runs under 14 MB cap").toBeGreaterThan(0);
      expect(
        wp.sort.thresholdBytes,
        "low-savings spilled cut must not build per-group thresholds",
      ).toBe(0);
    }
    //    (b) When GroupedRows overflows and falls back to GroupTopKOperator, releasing tracking
    //    first keeps the sorter in fast `"keys"` mode instead of starving it into `"compare"` mode.
    {
      const releaseSpy = vi.spyOn(GroupedRows.prototype, "releaseTracking");
      const gov = new Governor(14 << 20);
      try {
        const sql =
          "SELECT count(*)::int AS c, sum(length(w))::bigint AS sw FROM (SELECT id, p, v, w, row_number() OVER (PARTITION BY p ORDER BY v, id) AS r FROM wspill WHERE id > 0) s WHERE r <= 2000";
        const wp = await captureWindowProfile(sql, gov);
        expect(wp.groupedFallbacks, "must fall back from GroupedRows").toBeGreaterThan(0);
        expect(releaseSpy, "must release GroupedRows tracking before fallback").toHaveBeenCalled();
        expect(wp.sort.mode, "fallback sort must stay in keys mode").toBe("keys");
      } finally {
        releaseSpy.mockRestore();
      }
    }
  } finally {
    await core.close();
    await pg.exec("DROP TABLE IF EXISTS wr3; DROP TABLE IF EXISTS wspill");
  }
}, 60_000);

it("rankingBounds descends into recursive and apply subtrees and respects shared-use guards", async () => {
  const core = await new StorageCore().open();
  try {
    await pg.exec("DROP TABLE IF EXISTS wrec");
    for (const s of [
      "CREATE TABLE wrec (id INT PRIMARY KEY, p INT, v INT)",
      "INSERT INTO wrec VALUES (1, 1, 30), (2, 1, 10), (3, 1, 20), (4, 2, 50), (5, 2, 40)",
    ]) {
      await pg.exec(s);
      await core.execute(s);
    }
    const recSql = `WITH RECURSIVE r(id, p, v, depth) AS (
      SELECT id, p, v, 0 FROM (
        SELECT id, p, v, row_number() OVER (PARTITION BY p ORDER BY v) AS rn FROM wrec
      ) s WHERE rn <= 1
      UNION ALL
      SELECT w.id, w.p, w.v, r.depth + 1 FROM r JOIN wrec w ON w.p = r.p AND w.v > r.v WHERE r.depth < 1
    ) SELECT id, p, v, depth FROM r ORDER BY depth, p, v`;
    const recPlan = core.prepare(recSql).plan.root;
    expect(rankingBounds(recPlan).size, "recursive base top-K bound discovered").toBe(1);
    const expected = (await pg.query<Record<string, unknown>>(recSql)).rows.map((r) =>
      Object.values(r),
    );
    const actual = await core.execute(recSql);
    if (!("batches" in actual)) throw new Error("expected batches");
    expect(oracleRows(actual).map((r) => Object.values(r))).toEqual(expected);

    // In the recursive term the bound applies again at every level.
    const stepSql = `WITH RECURSIVE r(id, p, v, depth) AS (
      SELECT id, p, v, 0 FROM wrec WHERE v < 45
      UNION ALL
      SELECT id, p, v, depth FROM (
        SELECT w.id, w.p, w.v, r.depth + 1 AS depth,
          row_number() OVER (PARTITION BY w.p ORDER BY w.v DESC, w.id, r.id) AS rn
        FROM r JOIN wrec w ON w.p = r.p WHERE r.depth < 3
      ) s WHERE rn <= 2
    ) SELECT id, p, v, depth FROM r ORDER BY depth, p, v, id`;
    expect(rankingBounds(core.prepare(stepSql).plan.root).size).toBe(1);
    const levels = await core.execute(stepSql);
    if (!("batches" in levels)) throw new Error("expected batches");
    expect(oracleRows(levels).map((r) => Object.values(r))).toEqual(
      (await pg.query<Record<string, unknown>>(stepSql)).rows.map((r) => Object.values(r)),
    );

    // Apply outer & inner subtrees (and shared-use across apply must suppress the bound).
    const baseFilter = core.prepare(
      "SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY p ORDER BY v) AS rn FROM wrec) s WHERE rn <= 2",
    ).plan.root;
    const findWindow = (r: Rel): Extract<Rel, { op: "window" }> | null => {
      if (r.op === "window") return r;
      if ("input" in r) return findWindow(r.input);
      return null;
    };
    const win = findWindow(baseFilter);
    if (!win) throw new Error("expected window");
    const leaf: Rel = { op: "values", id: 99990, rows: [], output: baseFilter.output };
    const applyOuter: Rel = {
      op: "apply",
      id: 99991,
      mode: "exists",
      outer: baseFilter,
      inner: leaf,
      bindings: [],
      quantified: null,
      memoize: false,
      output: [...baseFilter.output, { name: "ok", type: { kind: "bool" }, nullable: false }],
    };
    const applyInner: Rel = {
      op: "apply",
      id: 99992,
      mode: "exists",
      outer: leaf,
      inner: baseFilter,
      bindings: [],
      quantified: null,
      memoize: false,
      output: [...leaf.output, { name: "ok", type: { kind: "bool" }, nullable: false }],
    };
    const applyShared: Rel = {
      op: "apply",
      id: 99993,
      mode: "exists",
      outer: baseFilter,
      inner: win,
      bindings: [],
      quantified: null,
      memoize: false,
      output: [...baseFilter.output, { name: "ok", type: { kind: "bool" }, nullable: false }],
    };
    expect(rankingBounds(applyOuter).get(win.id), "apply.outer bound").toEqual({
      kind: "const",
      k: 2,
    });
    expect(rankingBounds(applyInner).get(win.id), "apply.inner bound").toEqual({
      kind: "const",
      k: 2,
    });
    expect(rankingBounds(applyShared).size, "shared window across apply suppressed").toBe(0);
  } finally {
    await core.close();
    await pg.exec("DROP TABLE IF EXISTS wrec");
  }
}, 60_000);
