/**
 * Focused PGlite differential, memory-bound, phase-cut, cancellation and prepared-reuse coverage
 * for closing `json-parameter-document` and `union-all-phase-arm`.
 */
import { PGlite } from "@electric-sql/pglite";
import { describe, expect, it } from "vitest";
import type { Execution, ParameterValue, PreparedPlan } from "../exec/executor.js";
import { directChunkReads } from "../exec/scan.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import type { Batch } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const normal = (value: unknown): unknown => {
  if (typeof value === "bigint") return Number(value);
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "object" && value !== null) return JSON.stringify(value);
  return value;
};
const rowsOf = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((row) => Object.values(row).map(normal));
const bag = (rows: unknown[][]) =>
  [...rows].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));

let nextQueryId = 1;

async function collectBatches(execution: Execution, prepared: PreparedPlan): Promise<Batch[]> {
  const batches: Batch[] = [];
  for (;;) {
    const frame = await execution.results.next();
    if (frame === null) break;
    try {
      const payload = structuredClone(frame.payload);
      batches.push({
        length: payload.rowCount,
        selection: null,
        columns: payload.columns.map((vector, index) => {
          if (vector.form !== "flat")
            throw new TypeError("expected flat result frame in parity test");
          const type = prepared.columns[index]?.type;
          if (type === undefined) throw new TypeError("missing result column type");
          return { ...vector, type };
        }),
      });
    } finally {
      frame.release();
    }
  }
  return batches;
}

async function runWithGovernor(
  core: StorageCore,
  governor: Governor,
  prepared: PreparedPlan,
  params: readonly ParameterValue[] = [],
  signal?: AbortSignal,
) {
  const snapshot = core.harness.path.pin();
  try {
    const execution = prepared.execute({
      snapshot,
      statement: null,
      parameters: params,
      statementTime: 0n,
      ...(signal === undefined ? {} : { signal }),
      governor,
      spill: core.spill,
      queryId: nextQueryId++,
      reads: directChunkReads,
      sequences: null,
      sequenceSession: null,
      returning: "atExecuted",
    });
    const batches = await collectBatches(execution, prepared);
    await execution.executed;
    await execution.delivered;
    return oracleRows({ columns: prepared.columns, batches });
  } finally {
    snapshot.release();
  }
}

async function compareSql(
  pg: PGlite,
  core: StorageCore,
  sql: string,
  params: readonly ParameterValue[] = [],
  ordered = true,
  governor = new Governor(64 << 20),
): Promise<void> {
  const expected = (await pg.query<Record<string, unknown>>(sql, [...params])).rows;
  const prepared = core.prepare(sql);
  const rows = await runWithGovernor(core, governor, prepared, params);
  const actual = rowsOf(rows);
  const wanted = rowsOf(expected);
  if (ordered) expect(actual, sql).toEqual(wanted);
  else expect(bag(actual), sql).toEqual(bag(wanted));
  expect(core.spill.bytesInUse, `spill leak: ${sql}`).toBe(0);
  expect(governor.usedBytes, `grant leak: ${sql}`).toBe(0);
}

describe("Target 1: json-parameter-document parity and memory sizing", () => {
  it("matches PostgreSQL for JSON/JSONB parameters across DML, extraction, constructors, aggregates and control flow", async () => {
    const pg = new PGlite();
    const core = await new StorageCore(32).open();
    await pg.waitReady;
    const both = async (sql: string, params: readonly ParameterValue[] = []) => {
      await pg.query(sql, [...params]);
      await core.execute(sql, params);
    };
    try {
      await both("CREATE TABLE j(id INT PRIMARY KEY, jb JSONB, jr JSON)");
      await both("CREATE TABLE items(id INT PRIMARY KEY, grp TEXT, v INT)");
      await both("INSERT INTO items VALUES (1, 'x', 10), (2, 'x', 20), (3, 'y', 30)");

      // INSERT ... SELECT with JSONB and JSON parameters, including NULL and number spelling.
      await both("INSERT INTO j SELECT 1, ($1::text)::jsonb, ($2::text)::json", [
        '{"b": 2, "a": 1, "a": 3}',
        '{"n": 1.00, "s": "hi"}',
      ]);
      await both("INSERT INTO j SELECT 2, ($1::text)::jsonb, ($2::text)::json", [null, null]);
      await compareSql(pg, core, "SELECT id, jb::text AS jb, jr::text AS jr FROM j ORDER BY id");

      // Direct extraction on JSONB and JSON parameters (->, ->>, chained, array indexes).
      const doc = '{"a": {"nested": "val", "num": 42.50}, "arr": [10, 20, 30], "nil": null}';
      await compareSql(pg, core, "SELECT (($1::text)::jsonb -> 'a')::text AS v", [doc]);
      await compareSql(pg, core, "SELECT ($1::text)::jsonb ->> 'nil' AS v", [doc]);
      await compareSql(pg, core, "SELECT ($1::text)::jsonb -> 'a' ->> 'nested' AS v", [doc]);
      await compareSql(pg, core, "SELECT ($1::text)::jsonb -> 'arr' ->> -1 AS v", [doc]);
      await compareSql(pg, core, "SELECT (($1::text)::json -> 'a')::text AS v", [doc]);
      await compareSql(pg, core, "SELECT ($1::text)::json -> 'a' ->> 'num' AS v", [doc]);
      await compareSql(pg, core, "SELECT ($1::text)::json -> 'arr' ->> 1 AS v", [doc]);

      // Constructors and aggregates over JSON/JSONB parameters.
      await compareSql(pg, core, "SELECT jsonb_build_object('k', ($1::text)::jsonb)::text AS v", [
        '{"z": 1, "a": 2}',
      ]);
      await compareSql(pg, core, "SELECT json_build_object('k', ($1::text)::json)::text AS v", [
        '{"z": 1.00}',
      ]);
      await compareSql(
        pg,
        core,
        "SELECT jsonb_build_array(($1::text)::jsonb, ($2::text)::jsonb)::text AS v",
        ['{"x": 1}', null],
      );
      await compareSql(pg, core, "SELECT to_jsonb(($1::text)::jsonb)::text AS v", [
        '{"b":1,"a":2}',
      ]);
      await compareSql(pg, core, "SELECT to_json(($1::text)::json)::text AS v", ['{"n": 2.50}']);
      await compareSql(
        pg,
        core,
        "SELECT grp, json_agg(($1::text)::jsonb)::text AS a, jsonb_agg(($2::text)::json)::text AS b FROM items GROUP BY grp ORDER BY grp",
        ['{"tag": true}', '{"n": 1.00}'],
      );
      await compareSql(
        pg,
        core,
        "SELECT json_object_agg(id::text, ($1::text)::jsonb)::text AS o FROM items WHERE grp = 'x'",
        ['{"ok": 1}'],
      );

      // CASE, COALESCE, NULLIF, VALUES, derived projections, CTEs, joins, UNION ALL.
      await compareSql(
        pg,
        core,
        "SELECT COALESCE(($1::text)::jsonb, ($2::text)::jsonb) ->> 'k' AS v",
        [null, '{"k": "fallback"}'],
      );
      await compareSql(pg, core, "SELECT NULLIF($1::text, '')::jsonb ->> 'k' AS v", [
        '{"k": "kept"}',
      ]);
      await compareSql(pg, core, "SELECT NULLIF($1::text, '')::jsonb ->> 'k' AS v", [""]);
      await compareSql(pg, core, "SELECT NULLIF($1::text, '')::json ->> 'k' AS v", [
        '{"k": "kept_raw"}',
      ]);
      await compareSql(
        pg,
        core,
        "SELECT id, (CASE WHEN v > 15 THEN ($1::text)::json ELSE ($2::text)::json END) ->> 'p' AS p FROM items ORDER BY id",
        ['{"p": "big"}', '{"p": "small"}'],
      );
      await compareSql(
        pg,
        core,
        "SELECT raw::json ->> 'k' AS v FROM (VALUES ($1::text), ($2::text)) t(raw) ORDER BY 1",
        ['{"k": "one"}', '{"k": "two"}'],
      );
      await compareSql(
        pg,
        core,
        "WITH p AS (SELECT $1::text AS raw) SELECT items.id, p.raw::jsonb ->> 'k' AS k FROM items JOIN p ON items.id = 2",
        ['{"k": "joined"}'],
      );
      await compareSql(
        pg,
        core,
        "SELECT d ->> 'a' AS v FROM (SELECT ($1::text)::json AS d UNION ALL SELECT jr AS d FROM j) u ORDER BY 1 NULLS LAST",
        ['{"a": "from_param"}'],
      );

      // NULL parameter handling.
      await compareSql(pg, core, "SELECT ($1::text)::jsonb -> 'a' AS v", [null]);
      await compareSql(pg, core, "SELECT ($1::text)::json ->> 'a' AS v", [null]);
      await compareSql(pg, core, "SELECT jsonb_build_object('k', ($1::text)::jsonb)::text AS v", [
        null,
      ]);

      // Invalid JSON parameter strings must raise exact SQLSTATE 22P02 like PostgreSQL.
      for (const badSql of [
        "SELECT ($1::text)::jsonb",
        "SELECT ($1::text)::json",
        "SELECT ($1::text)::json -> 'a'",
        "SELECT ($1::text)::jsonb ->> 'a'",
        "INSERT INTO j(id, jb) SELECT 99, ($1::text)::jsonb",
        "INSERT INTO j(id, jr) SELECT 99, ($1::text)::json",
      ]) {
        await expect(pg.query(badSql, ["{not json}"]), badSql).rejects.toMatchObject({
          code: "22P02",
        });
        await expect(core.execute(badSql, ["{not json}"]), badSql).rejects.toMatchObject({
          sqlState: "22P02",
        });
      }
      expect(core.spill.bytesInUse).toBe(0);
    } finally {
      await core.close();
      await pg.close();
    }
  }, 60_000);

  it("sizes bound JSON parameter workspaces under tight caps, refuses cleanly with 53200, and supports prepared re-execution", async () => {
    const core = await new StorageCore(32).open();
    const governor = new Governor(12 << 20);
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, label TEXT)");
      await core.execute("INSERT INTO t VALUES (1, 'row1')");

      // Large raw ::json parameter (256 KiB): succeeds only when bound parameter bytes size
      // JsonMemorySlice; omitting bound parameter bytes (Mutant 1) crashes with an input-bound error.
      const mediumPayload = "x".repeat(256 * 1024);
      const mediumDoc = `{"v":"${mediumPayload}"}`;

      const rawPrepared = core.prepare("SELECT ($1::text)::json ->> 'v' AS v");

      // Small -> large -> small on the SAME prepared raw ::json statement.
      expect(await runWithGovernor(core, governor, rawPrepared, ['{"v":"tiny"}'])).toEqual([
        { v: "tiny" },
      ]);
      expect(await runWithGovernor(core, governor, rawPrepared, [mediumDoc])).toEqual([
        { v: mediumPayload },
      ]);
      expect(await runWithGovernor(core, governor, rawPrepared, ['{"v":"back-to-small"}'])).toEqual(
        [{ v: "back-to-small" }],
      );
      expect(core.spill.bytesInUse).toBe(0);
      expect(governor.usedBytes).toBe(0);

      // Multi-column fanout and table-joined raw ::json with a 256 KiB parameter.
      const fanoutPrepared = core.prepare(
        "SELECT ($1::text)::json ->> 'v' AS a, ($1::text)::json ->> 'v' AS b, ($1::text)::json ->> 'v' AS c",
      );
      expect(await runWithGovernor(core, governor, fanoutPrepared, [mediumDoc])).toEqual([
        { a: mediumPayload, b: mediumPayload, c: mediumPayload },
      ]);

      const joinedPrepared = core.prepare(
        "SELECT id, ($1::text)::json ->> 'v' AS v FROM t ORDER BY id",
      );
      expect(await runWithGovernor(core, governor, joinedPrepared, [mediumDoc])).toEqual([
        { id: 1, v: mediumPayload },
      ]);
      expect(core.spill.bytesInUse).toBe(0);
      expect(governor.usedBytes).toBe(0);

      // Tight memory cap refusal: a 3 MiB raw ::json parameter under a 12 MiB cap needs
      // parameter + workspace + 4x result progress (> 12 MiB) and MUST refuse cleanly with 53200.
      const hugeDoc = `{"v":"${"y".repeat(3 * 1024 * 1024)}"}`;
      const rawRefusal: unknown = await runWithGovernor(core, governor, rawPrepared, [
        hugeDoc,
      ]).then(
        () => undefined,
        (err: unknown) => err,
      );
      expect(rawRefusal).toBeInstanceOf(MemoryAdmissionError);
      expect(rawRefusal).toMatchObject({ sqlState: "53200" });
      expect(core.spill.bytesInUse).toBe(0);
      expect(governor.usedBytes).toBe(0);

      // Same prepared statement still works afterward with a small parameter (no poisoned state).
      expect(await runWithGovernor(core, governor, rawPrepared, ['{"v":"after-53200"}'])).toEqual([
        { v: "after-53200" },
      ]);
      expect(governor.usedBytes).toBe(0);

      // Expanding ::jsonb prepared statement: small -> medium -> oversized 53200 -> small.
      const jsonbPrepared = core.prepare("SELECT ($1::text)::jsonb ->> 'v' AS v");
      expect(await runWithGovernor(core, governor, jsonbPrepared, ['{"v":"small-b"}'])).toEqual([
        { v: "small-b" },
      ]);
      expect(await runWithGovernor(core, governor, jsonbPrepared, [mediumDoc])).toEqual([
        { v: mediumPayload },
      ]);
      const jsonbRefusal: unknown = await runWithGovernor(core, governor, jsonbPrepared, [
        `{"v":"${"z".repeat(4 * 1024 * 1024)}"}`,
      ]).then(
        () => undefined,
        (err: unknown) => err,
      );
      expect(jsonbRefusal).toBeInstanceOf(MemoryAdmissionError);
      expect(jsonbRefusal).toMatchObject({ sqlState: "53200" });
      expect(core.spill.bytesInUse).toBe(0);
      expect(governor.usedBytes).toBe(0);
      expect(
        await runWithGovernor(core, governor, jsonbPrepared, ['{"v":"small-after-jsonb-53200"}']),
      ).toEqual([{ v: "small-after-jsonb-53200" }]);
      expect(core.spill.bytesInUse).toBe(0);
      expect(governor.usedBytes).toBe(0);
    } finally {
      await core.close();
    }
  }, 60_000);
});

describe("Target 2: union-all-phase-arm continuation, nesting, wrappers and pressure", () => {
  it("never replays completed arms across producer-phase cuts and matches PostgreSQL across all wrappers", async () => {
    const pg = new PGlite();
    const core = await new StorageCore(32).open();
    await pg.waitReady;
    const both = async (sql: string) => {
      await pg.query(sql);
      await core.execute(sql);
    };
    try {
      await both("CREATE TABLE a(id INT PRIMARY KEY, k INT, v TEXT)");
      await both("CREATE TABLE b(id INT PRIMARY KEY, k INT, w TEXT)");
      await both("CREATE TABLE dst(k INT, v TEXT)");
      await both(
        "INSERT INTO a VALUES (1, 1, 'alpha'), (2, 1, 'beta'), (3, 2, 'gamma'), (4, 2, NULL)",
      );
      await both("INSERT INTO b VALUES (1, 1, 'one'), (2, 3, 'three'), (3, 3, 'four')");

      // 1. Plain arm 1 delivers rows, then arm 2 cuts a producer phase (concat / JSONB).
      // Mutant 2 (omitting completed-arm skipping) duplicates arm 1 rows here!
      await compareSql(
        pg,
        core,
        "SELECT k, v FROM a UNION ALL SELECT k, w || '!' AS v FROM b",
        [],
        false,
      );

      // 2. Multi-arm (4 arms) with phase cuts in arms 1, 2, and 4 + multi-phase JsonWorkspaceGrowth
      // inside arm 2 (exceeding initial 4 KiB JSON workspace via repeat/concat!).
      const big = "q".repeat(8192);
      await compareSql(
        pg,
        core,
        `SELECT k, v FROM a
         UNION ALL
         SELECT k, w || '${big}' FROM b
         UNION ALL
         SELECT k, v FROM a WHERE k = 1
         UNION ALL
         SELECT k, jsonb_build_object('w', w, 'id', id)::text FROM b`,
        [],
        false,
      );

      // 3. JSON aggregate (JsonAggregateOperator) in arm 2 after arm 1 delivered rows.
      await compareSql(
        pg,
        core,
        `SELECT k, v FROM a WHERE id = 1
         UNION ALL
         SELECT k, json_agg(w ORDER BY id)::text FROM b GROUP BY k
         UNION ALL
         SELECT k, jsonb_agg(v ORDER BY id)::text FROM a GROUP BY k`,
        [],
        false,
      );

      // 4. Nested UNION ALL (3 levels deep) with phase cuts at each level.
      await compareSql(
        pg,
        core,
        `SELECT k, v FROM (
           SELECT k, v FROM a
           UNION ALL
           SELECT k, w || '_inner' FROM b
         ) l
         UNION ALL
         SELECT k, v FROM (
           SELECT k, w AS v FROM b
           UNION ALL
           SELECT k, v || '_deep' FROM a
         ) r`,
        [],
        false,
      );

      // 5. ROLLUP, CUBE, and GROUPING SETS over text concat, JSONB, and JSON parameters!
      for (const grouping of ["ROLLUP (k, v)", "CUBE (k, v)", "GROUPING SETS ((k), (v), ())"]) {
        await compareSql(
          pg,
          core,
          `SELECT k, v, count(*) AS n, sum(k) AS s
           FROM (
             SELECT k, v || '!' AS v FROM a
             UNION ALL
             SELECT k, w || '?' AS v FROM b
           ) u
           GROUP BY ${grouping}
           ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3, 4 NULLS LAST`,
        );
      }
      await compareSql(
        pg,
        core,
        `SELECT k, tag, count(*) AS n
         FROM (
           SELECT k, ($1::text)::jsonb ->> 't' AS tag FROM a
           UNION ALL
           SELECT k, jsonb_build_object('w', w) ->> 'w' AS tag FROM b
         ) u
         GROUP BY ROLLUP (k, tag)
         ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3`,
        ['{"t": "param_tag"}'],
      );

      // 6. Wrappers above UNION ALL with phase arms:
      // ORDER BY + LIMIT/OFFSET
      await compareSql(
        pg,
        core,
        "SELECT k, v FROM a UNION ALL SELECT k, w || '!' FROM b ORDER BY 1, 2 NULLS LAST LIMIT 4 OFFSET 2",
      );
      // Direct LIMIT / OFFSET crossing arm boundary and stopping in arm 1
      await compareSql(
        pg,
        core,
        "SELECT 1 AS k, 'first' AS v UNION ALL SELECT k, w || '!' FROM b LIMIT 1",
      );
      // Wide arm 1 row stopped by LIMIT 1 before phase arm 2 (verifies ResultSink progress funding)
      const wide = "w".repeat(128 * 1024);
      await compareSql(
        pg,
        core,
        `SELECT 1 AS k, '${wide}' AS v UNION ALL SELECT k, w || '!' FROM b LIMIT 1`,
      );
      // OFFSET crossing from arm 1 into phase arm 2
      await compareSql(
        pg,
        core,
        "SELECT 1 AS k, 'a' AS v UNION ALL SELECT 2 AS k, 'b' || '!' AS v UNION ALL SELECT 3 AS k, 'c' || '?' AS v LIMIT 2 OFFSET 1",
      );
      // GROUP BY above UNION ALL with phase arms
      await compareSql(
        pg,
        core,
        "SELECT k, count(*) AS n, min(v) AS lo FROM (SELECT k, v FROM a UNION ALL SELECT k, w || '!' FROM b) u GROUP BY k ORDER BY k",
      );
      // HashJoin (both probe and build sides) over UNION ALL with phase arms
      await compareSql(
        pg,
        core,
        `SELECT u.k, u.v, b.w
         FROM (SELECT k, v FROM a UNION ALL SELECT k, v || '!' FROM a) u
         JOIN b ON b.k = u.k
         ORDER BY 1, 2 NULLS LAST, 3`,
      );
      await compareSql(
        pg,
        core,
        `SELECT a.id, u.v
         FROM a
         JOIN (SELECT k, w AS v FROM b UNION ALL SELECT k, w || '!' AS v FROM b) u ON a.k = u.k
         ORDER BY 1, 2`,
      );
      // WindowOperator above UNION ALL with phase arms
      await compareSql(
        pg,
        core,
        `SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v NULLS LAST) AS rn
         FROM (SELECT k, v FROM a UNION ALL SELECT k, w || '!' FROM b) u
         ORDER BY 1, 3, 2 NULLS LAST`,
      );
      // EXCEPT / INTERSECT / UNION combined with UNION ALL phase arms
      await compareSql(
        pg,
        core,
        `(SELECT k, v FROM a UNION ALL SELECT k, w || '!' FROM b)
         EXCEPT
         SELECT k, v FROM a WHERE k = 1
         ORDER BY 1, 2 NULLS LAST`,
      );
      // Outer JsonPhaseOperator over UNION ALL with plain arm 1 + phase arm 2
      await compareSql(
        pg,
        core,
        `SELECT k, v || '?' AS v
         FROM (SELECT k, v FROM a UNION ALL SELECT k, w || '!' FROM b) u
         ORDER BY 1, 2 NULLS LAST`,
      );
      // INSERT INTO dst from UNION ALL with plain arm 1 + phase arm 2
      await pg.query("DELETE FROM dst");
      await core.execute("DELETE FROM dst");
      const ins = "INSERT INTO dst SELECT k, v FROM a UNION ALL SELECT k, w || '!' FROM b";
      const pgIns = await pg.query(ins);
      const nextIns = await core.execute(ins);
      if ("rowCount" in nextIns) expect(nextIns.rowCount).toBe(pgIns.affectedRows);
      await compareSql(pg, core, "SELECT k, v FROM dst ORDER BY 1, 2 NULLS LAST");

      // Combined Target 1 + Target 2: JSON parameter in UNION ALL arms.
      await compareSql(
        pg,
        core,
        `SELECT id, ($1::text)::json ->> 'x' AS v FROM a WHERE id = 1
         UNION ALL
         SELECT id, ($2::text)::jsonb ->> 'y' AS v FROM b`,
        ['{"x": "from_json"}', '{"y": "from_jsonb"}'],
        false,
      );
    } finally {
      await core.close();
      await pg.close();
    }
  }, 120_000);

  it("handles tight memory caps with spilling and HybridAggregate eviction in arm 2 without replaying arm 1", async () => {
    const pg = new PGlite();
    const core = await new StorageCore(64).open();
    const tight = new Governor(12 << 20);
    await pg.waitReady;
    const both = async (sql: string) => {
      await pg.query(sql);
      await core.execute(sql);
    };
    try {
      await both("CREATE TABLE s1(id INT PRIMARY KEY, k INT, v TEXT)");
      await both("CREATE TABLE s2(id INT PRIMARY KEY, k TEXT, v INT)");
      const pad = "p".repeat(600);
      const rows1 = Array.from(
        { length: 60 },
        (_, i) => `(${String(i)}, ${String(i % 10)}, 'r${String(i)}_${pad.slice(0, 80)}')`,
      ).join(", ");
      const rows2 = Array.from(
        { length: 400 },
        (_, i) => `(${String(i)}, 'key_${String(i)}_${pad}', ${String(i)})`,
      ).join(", ");
      await both(`INSERT INTO s1 VALUES ${rows1}`);
      await both(`INSERT INTO s2 VALUES ${rows2}`);

      // Multi-arm phase cuts with wide payloads forcing JsonWorkspaceGrowth and checkpoint spill.
      await compareSql(
        pg,
        core,
        `SELECT id, v FROM s1 WHERE id < 20
         UNION ALL
         SELECT id, v || '${"m".repeat(16 * 1024)}' FROM s1 WHERE id < 5
         UNION ALL
         SELECT id, v || '!' FROM s1 WHERE id >= 20 AND id < 35`,
        [],
        false,
        tight,
      );

      // Arm 1 delivers rows; Arm 2 runs a grouped aggregate over wide keys under tight cap.
      // Use a cap tight enough that HybridAggregate in arm 2 spills/cuts while arm 1 has already
      // delivered rows, proving arm 1 is checkpointed and never replayed.
      await compareSql(
        pg,
        core,
        `SELECT k::text AS grp, count(*) AS n FROM s1 GROUP BY k
         UNION ALL
         SELECT k AS grp, sum(v) AS n FROM s2 GROUP BY k`,
        [],
        false,
        tight,
      );
      // Verify the 3-arm phase-cut query actually spilled/checkpointed arm 1 across phase cuts.
      const cutPrepared = core.prepare(
        `SELECT id, v FROM s1 WHERE id < 20
         UNION ALL
         SELECT id, v || '${"m".repeat(16 * 1024)}' FROM s1 WHERE id < 5
         UNION ALL
         SELECT id, v || '!' FROM s1 WHERE id >= 20 AND id < 35`,
      );
      const cutSnap = core.harness.path.pin();
      try {
        const exec = cutPrepared.execute({
          snapshot: cutSnap,
          statement: null,
          parameters: [],
          statementTime: 0n,
          governor: tight,
          spill: core.spill,
          queryId: nextQueryId++,
          reads: directChunkReads,
          sequences: null,
          sequenceSession: null,
          returning: "atExecuted",
        });
        const batches = await collectBatches(exec, cutPrepared);
        const summary = await exec.executed;
        await exec.delivered;
        expect(oracleRows({ columns: cutPrepared.columns, batches })).toHaveLength(40);
        const setOpProfile = summary.profile.operators.find((op) => op.op === "setOp");
        expect(setOpProfile?.spilledBytes ?? 0).toBeGreaterThan(0);
      } finally {
        cutSnap.release();
      }
      expect(core.spill.bytesInUse).toBe(0);
      expect(tight.usedBytes).toBe(0);
    } finally {
      await core.close();
      await pg.close();
    }
  }, 120_000);

  it("cleans up grants and spill files when cancelled mid-arm during a phased UNION ALL", async () => {
    const core = await new StorageCore(32).open();
    try {
      await core.execute("CREATE TABLE big(id INT PRIMARY KEY, v TEXT)");
      const values = Array.from(
        { length: 200 },
        (_, i) => `(${String(i)}, 'row_${String(i)}_${"x".repeat(256)}')`,
      ).join(", ");
      await core.execute(`INSERT INTO big VALUES ${values}`);
      const baseline = core.harness.governor.usedBytes;

      const sql = `SELECT id, v || '_arm1' AS v FROM big
        UNION ALL
        SELECT id, v || '_arm2' AS v FROM big
        UNION ALL
        SELECT id, v || '_arm3' AS v FROM big`;
      const prepared = core.prepare(sql);
      // Abort across both immediate (microtask) and delayed (mid-arm timer) points.
      for (const delayMs of [0, 5]) {
        const controller = new AbortController();
        const run = core.start(prepared, [], controller.signal);
        const timer =
          delayMs === 0
            ? (queueMicrotask(() => controller.abort(new Error("cancel mid-union"))), null)
            : setTimeout(() => controller.abort(new Error("cancel mid-union timer")), delayMs);
        try {
          await Promise.allSettled([
            collectBatches(run.execution, prepared),
            run.execution.executed,
            run.execution.delivered,
          ]);
        } finally {
          if (timer !== null) clearTimeout(timer);
          await run.execution.settled?.();
          run.release();
        }
        if (controller.signal.aborted)
          await expect(run.execution.executed).rejects.toMatchObject({ sqlState: "57014" });
        expect(core.spill.bytesInUse).toBe(0);
        expect(core.harness.governor.usedBytes).toBe(baseline);
      }

      // Subsequent query on the same store succeeds cleanly.
      const after = await core.execute("SELECT 'ok' || '!' AS v UNION ALL SELECT 'done'");
      if (!("batches" in after)) throw new Error("Expected rows after cancel");
      expect(oracleRows(after)).toEqual([{ v: "ok!" }, { v: "done" }]);
      expect(core.spill.bytesInUse).toBe(0);
      expect(core.harness.governor.usedBytes).toBe(baseline);
    } finally {
      await core.close();
    }
  }, 60_000);

  it("closes unconsumed resume phase files when a filter + LIMIT stops during UNION ALL replay", async () => {
    const pg = new PGlite();
    const core = await new StorageCore(32).open();
    try {
      for (const ddl of [
        "CREATE TABLE a(id INT PRIMARY KEY, k INT, v TEXT)",
        "CREATE TABLE b(id INT PRIMARY KEY, k INT, w TEXT)",
        "INSERT INTO a VALUES (1, 10, 'alpha'), (2, 20, 'beta'), (3, 10, 'gamma'), (4, 30, 'delta')",
        "INSERT INTO b VALUES (5, 10, 'eps'), (6, 20, 'zeta'), (7, 40, 'eta')",
      ]) {
        await pg.exec(ddl);
        await core.execute(ddl);
      }
      const baseline = core.harness.governor.usedBytes;
      const twoArm =
        "SELECT * FROM (SELECT id, v FROM a UNION ALL SELECT id, w || '!' FROM b) u WHERE id > 1 LIMIT 2";
      const threeArm =
        "SELECT * FROM (SELECT id, v FROM a UNION ALL SELECT id, w || '!' FROM b UNION ALL SELECT id, v || '?' FROM a) u WHERE id > 1 LIMIT 4";

      for (let i = 0; i < 20; i++) {
        await compareSql(pg, core, twoArm);
        expect(core.spill.bytesInUse, `two-arm run ${String(i)}`).toBe(0);
        expect(core.harness.governor.usedBytes).toBe(baseline);
      }
      await compareSql(pg, core, threeArm);
      expect(core.spill.bytesInUse).toBe(0);
      expect(core.harness.governor.usedBytes).toBe(baseline);
    } finally {
      await core.close();
      await pg.close();
    }
  }, 60_000);
});
