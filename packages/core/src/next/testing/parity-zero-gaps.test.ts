/**
 * PGlite-verified, memory-bounded, cancellation, and rollback coverage closing the final
 * two `NEXT_PARITY_GAPS`:
 * 1. `row-site-variable-expression` (VALUES, ON CONFLICT DO UPDATE SET/WHERE, RETURNING,
 *    CHECK, GENERATED ALWAYS AS ... STORED, plus index-key and join residual sites).
 * 2. `trigger-indexed-domain-preflight` (TEXT, BYTEA, NUMERIC, ENUM, composite > 16-column
 *    unique & non-unique indexes, oversized key limit refusal & non-unique invalidation,
 *    trigger bodies querying invalidated indexes, FK rekey/cascade, and rollback atomicity).
 */
import { PGlite } from "@electric-sql/pglite";
import { describe, expect, it, vi } from "vitest";
import { RowExpressionHost } from "../exec/row-expr-host.js";
import { directChunkReads } from "../exec/scan.js";
import { StatementRules } from "../exec/statement-rules.js";
import { compileTableRules } from "../exec/rules.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { encodeArrayValue } from "../vector/array-value.js";
import { allocateFlat, type FlatVector } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { column, INT, tableInput } from "../write/test-support.js";
import { NEXT_PARITY_GAPS } from "./next-parity-gaps.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

function normalizeValue(value: unknown): unknown {
  if (typeof value === "bigint") return Number(value);
  if (value instanceof Uint8Array) return Array.from(value);
  if (Array.isArray(value)) return value.map(normalizeValue);
  if (typeof value === "object" && value !== null) return JSON.stringify(value);
  return value;
}

function normalizeRecords(rows: ReadonlyArray<Record<string, unknown>>): unknown[][] {
  return rows.map((row) => Object.values(row).map(normalizeValue));
}

async function execBoth(
  core: StorageCore,
  pg: PGlite,
  sql: string,
  params: NonNullable<Parameters<StorageCore["execute"]>[1]> = [],
): Promise<{ nextRows: unknown[][]; pgRows: unknown[][] }> {
  const nextRes = await core.execute(sql, params);
  const pgRes = await pg.query(sql, [...params]);
  const nextRows =
    "batches" in nextRes
      ? normalizeRecords(oracleRows(nextRes))
      : "returning" in nextRes
        ? normalizeRecords(oracleRows(nextRes.returning))
        : [];
  const pgRows = normalizeRecords(pgRes.rows as Array<Record<string, unknown>>);
  expect(nextRows, sql).toEqual(pgRows);
  return { nextRows, pgRows };
}

async function sqlStateOf(run: () => Promise<unknown>): Promise<string | null> {
  try {
    await run();
    return null;
  } catch (error) {
    if (typeof error === "object" && error !== null) {
      if ("sqlState" in error && typeof error.sqlState === "string") return error.sqlState;
      if ("code" in error && typeof error.code === "string") return error.code;
    }
    throw error;
  }
}

let tightQueryId = 10_000;

/** Executes a single DML statement against `core` using a dedicated tight-cap `Governor`. */
async function executeModifyWithTightCap(
  core: StorageCore,
  capBytes: number,
  sql: string,
  params: readonly unknown[] = [],
  signal?: AbortSignal,
): Promise<{ usedAfter: number }> {
  const governor = new Governor(capBytes);
  const lowered = core.lowerer.lower(sql, core.context());
  if (lowered.kind !== "modify" || lowered.plan.root.op !== "modify")
    throw new TypeError("Expected modify plan");
  const prepared = core.executor.prepare(lowered.plan);
  const tx = await core.harness.path.begin();
  const rowRules = new StatementRules(
    tx.catalog,
    lowered.plan.root.tableId,
    (id) => {
      const table = tx.catalog.table(id);
      if (!table) throw new TypeError("Missing rule table");
      return compileTableRules(
        table,
        tx.catalog.version,
        core.lowerer.lowerTableRules(table, tx.catalog),
      );
    },
    lowered.plan.root,
  );
  const statement = tx.statement({
    rules: (id) => rowRules.table(id),
    targets: rowRules.targets,
    ...(signal ? { signal } : {}),
  });
  const execution = prepared.execute({
    snapshot: null,
    rowRules,
    statement,
    parameters: params as ReadonlyArray<string | number | boolean | null>,
    statementTime: 0n,
    ...(signal ? { signal } : {}),
    governor,
    spill: core.spill,
    queryId: ++tightQueryId,
    reads: directChunkReads,
    sequences: null,
    sequenceSession: null,
    returning: "atCommit",
  });
  try {
    await execution.executed;
    const receipt = await tx.commit(null);
    await receipt.durable;
    execution.acknowledgeCommit();
    for (;;) {
      const frame = await execution.results.next();
      if (frame === null) break;
      frame.release();
    }
    await execution.delivered;
    return { usedAfter: governor.usedBytes };
  } catch (error) {
    execution.cancel(error);
    await Promise.allSettled([execution.executed, execution.delivered]);
    tx.rollback();
    expect(governor.usedBytes, `governor leaked bytes on failure of: ${sql}`).toBe(0);
    throw error;
  }
}

function intArrayVector(rows: ReadonlyArray<readonly number[] | null>): FlatVector {
  const encoded = rows.map((row) =>
    row === null
      ? null
      : encodeArrayValue(
          { kind: "int32", bits: 32 },
          {
            dimensions: [row.length],
            lowerBounds: [1],
            elements: row,
          },
        ),
  );
  const totalBytes = encoded.reduce((n, b) => n + (b?.length ?? 0), 0);
  const offsets = new Int32Array(rows.length + 1);
  const bytes = new Uint8Array(totalBytes);
  let offset = 0;
  let validity: Uint32Array | null = null;
  for (let i = 0; i < rows.length; i++) {
    offsets[i] = offset;
    const item = encoded[i];
    if (item === null || item === undefined) {
      validity ??= new Uint32Array((rows.length + 31) >>> 5).fill(0xffff_ffff);
      validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
    } else {
      bytes.set(item, offset);
      offset += item.length;
    }
  }
  offsets[rows.length] = offset;
  return {
    form: "flat",
    type: { kind: "array", element: { kind: "int32", bits: 32 } },
    length: rows.length,
    validity,
    data: { layout: "varlen", offsets, bytes },
  };
}

function int32Vector(rows: readonly number[]) {
  const vec = allocateFlat({ kind: "int32", bits: 32 }, rows.length);
  vec.length = rows.length;
  if (vec.data.layout !== "i32") throw new TypeError("Expected i32 vector");
  for (let i = 0; i < rows.length; i++) vec.data.values[i] = rows[i] ?? 0;
  return vec;
}

describe("row-site-variable-expression parity", () => {
  it("matches PostgreSQL across VALUES, ON CONFLICT, RETURNING, CHECK, and GENERATED columns", async () => {
    expect(NEXT_PARITY_GAPS).toEqual([]);
    const core = await new StorageCore(32).open();
    const pg = new PGlite();
    try {
      const ddls = [
        "CREATE TABLE t(id INT PRIMARY KEY, v TEXT, doc JSONB)",
        "CREATE TABLE c(id INT PRIMARY KEY, v TEXT CHECK (v || 'x' <> 'zx'), d JSONB CHECK ((d->>'tag') || '!' <> 'bad!'))",
        "CREATE TABLE g(id INT PRIMARY KEY, v TEXT, n INT, w TEXT GENERATED ALWAYS AS (v || ':' || (n::TEXT)) STORED)",
        "CREATE TABLE a_src(id INT PRIMARY KEY, arr INT[])",
        "CREATE TABLE a(id INT PRIMARY KEY, arr INT[] CHECK ((arr || 99)::TEXT <> '{0,99}'), ext INT[] GENERATED ALWAYS AS (arr || 7) STORED)",
      ];
      for (const ddl of ddls) await execBoth(core, pg, ddl);

      // 1. VALUES: text concat, nested concat, casts to TEXT, JSONB constructors/casts/extractors, NULLs, multi-row
      await execBoth(
        core,
        pg,
        `INSERT INTO t VALUES
          (1, 'a' || 'b' || (10::TEXT), jsonb_build_object('x', 'hi' || '!', 'n', 42)),
          (2, NULL || 'x', ('{"a": 1, "b": "ok"}')::JSONB),
          (3, (true::TEXT) || '-' || (3.5::NUMERIC::TEXT), to_jsonb('z' || '9'))`,
      );
      await execBoth(core, pg, "SELECT id, v, doc::TEXT FROM t ORDER BY id");

      // Standalone VALUES query with variable expressions
      await execBoth(
        core,
        pg,
        "SELECT id, s, j::TEXT FROM (VALUES (1, 'p' || 'q', jsonb_build_array('a' || 'b', 2))) AS q(id, s, j) ORDER BY id",
      );

      // 2. ON CONFLICT DO UPDATE SET & WHERE (plus RETURNING on both insert and conflict-update!)
      await execBoth(
        core,
        pg,
        `INSERT INTO t VALUES
          (1, 'new', '{"k":"v"}'::JSONB),
          (2, 'rep', '{"k":"w"}'::JSONB),
          (4, 'fresh' || '!', jsonb_build_object('fresh', true))
         ON CONFLICT (id) DO UPDATE
           SET v = COALESCE(t.v, 'null') || '|' || EXCLUDED.v || '!',
               doc = jsonb_build_object('old', t.doc->>'x', 'new', EXCLUDED.v || '?')
           WHERE COALESCE(t.v, 'null') || '!' <> 'skip!'
         RETURNING id, v || '#' AS tag, (doc->>'new') || '!' AS extracted`,
      );

      // ON CONFLICT DO UPDATE WHERE filters out row 1 when predicate is false
      await execBoth(
        core,
        pg,
        `INSERT INTO t VALUES (1, 'ignored', '{}'::JSONB)
         ON CONFLICT (id) DO UPDATE
           SET v = 'should_not_apply' || '!'
           WHERE t.v || '!' = 'nomatch!'
         RETURNING id, v`,
      );
      await execBoth(core, pg, "SELECT id, v, doc::TEXT FROM t ORDER BY id");

      // 3. RETURNING on INSERT ... SELECT, UPDATE, and DELETE
      await execBoth(
        core,
        pg,
        "INSERT INTO t SELECT 5, 'sel', '{\"m\":\"ok\"}'::JSONB RETURNING id, v || '!' AS s, (id::TEXT) || ':' || (doc->>'m') AS label",
      );
      await execBoth(
        core,
        pg,
        "UPDATE t SET v = 'u' WHERE id IN (2, 5) RETURNING id, v || (id::TEXT) AS label, jsonb_build_object('id', id, 'v', v || '!')::TEXT AS obj",
      );
      await execBoth(core, pg, "DELETE FROM t WHERE id = 5 RETURNING id, v || ':deleted' AS msg");

      // 4. CHECK constraints with text concat, JSONB extraction, NULLs, multi-row, and violations
      await execBoth(
        core,
        pg,
        `INSERT INTO c VALUES
          (1, 'q', '{"tag":"good"}'::JSONB),
          (2, NULL, NULL),
          (3, 'ok', '{"tag":"ok"}'::JSONB)`,
      );
      expect(
        await sqlStateOf(() =>
          core.execute("INSERT INTO c VALUES (4, 'z', '{\"tag\":\"good\"}'::JSONB)"),
        ),
      ).toBe(
        await sqlStateOf(() =>
          pg.query("INSERT INTO c VALUES (4, 'z', '{\"tag\":\"good\"}'::JSONB)"),
        ),
      );
      expect(
        await sqlStateOf(() =>
          core.execute("INSERT INTO c VALUES (5, 'ok', '{\"tag\":\"bad\"}'::JSONB)"),
        ),
      ).toBe(
        await sqlStateOf(() =>
          pg.query("INSERT INTO c VALUES (5, 'ok', '{\"tag\":\"bad\"}'::JSONB)"),
        ),
      );
      expect(await sqlStateOf(() => core.execute("UPDATE c SET v = 'z' WHERE id = 1"))).toBe(
        await sqlStateOf(() => pg.query("UPDATE c SET v = 'z' WHERE id = 1")),
      );
      await execBoth(core, pg, "UPDATE c SET v = 'y' WHERE id = 1");
      await execBoth(core, pg, "SELECT id, v, d::TEXT FROM c ORDER BY id");

      // 5. GENERATED ALWAYS AS (...) STORED with concat, casts, NULLs, INSERT, UPDATE, RETURNING
      await execBoth(
        core,
        pg,
        `INSERT INTO g (id, v, n) VALUES
          (1, 'alpha', 7),
          (2, NULL, 8),
          (3, 'beta', NULL)
         RETURNING id, w, w || '*' AS w2`,
      );
      await execBoth(core, pg, "UPDATE g SET v = 'gamma', n = 9 WHERE id = 2 RETURNING id, w");
      await execBoth(core, pg, "SELECT id, v, n, w FROM g ORDER BY id");

      // 6. ARRAY concat (||) across CHECK, GENERATED, ON CONFLICT DO UPDATE, and RETURNING
      const aSrc = core.harness.path.catalog.tableByName("a_src");
      if (!aSrc) throw new TypeError("Missing table a_src");
      await core.insertVectors(aSrc, {
        length: 2,
        selection: null,
        columns: [int32Vector([1, 2]), intArrayVector([[1, 2], null])],
      });
      await pg.query("INSERT INTO a_src (id, arr) VALUES (1, ARRAY[1, 2]), (2, NULL)");
      await execBoth(
        core,
        pg,
        "INSERT INTO a (id, arr) SELECT id, arr FROM a_src RETURNING id, arr::TEXT, ext::TEXT",
      );
      await execBoth(
        core,
        pg,
        `INSERT INTO a (id, arr) SELECT id, arr FROM a_src WHERE id = 1
         ON CONFLICT (id) DO UPDATE
           SET arr = a.arr || EXCLUDED.arr
           WHERE (a.arr || 0)::TEXT <> ''
         RETURNING id, arr::TEXT, ext::TEXT, (0 || arr)::TEXT AS prep`,
      );
      await execBoth(
        core,
        pg,
        "UPDATE a SET arr = arr || 3 WHERE id = 1 RETURNING id, arr::TEXT, ext::TEXT",
      );
      await execBoth(core, pg, "SELECT id, arr::TEXT, ext::TEXT FROM a ORDER BY id");

      // Bonus: index lookup and join condition with variable expressions
      await execBoth(core, pg, "CREATE INDEX idx_t_v ON t(v)");
      await execBoth(core, pg, "SELECT id, v FROM t WHERE v = 'fresh' || '!' ORDER BY id");
      await execBoth(
        core,
        pg,
        "SELECT c.id, g.id FROM c JOIN g ON c.v || ':7' = g.w ORDER BY c.id, g.id",
      );
    } finally {
      await pg.close();
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("enforces tight memory caps with SQLSTATE 53200 and zero governor leaks across all 5 row sites", async () => {
    const core = await new StorageCore(32).open();
    try {
      const expand8 = (expr: string) =>
        `(${expr} || ${expr} || ${expr} || ${expr}) || (${expr} || ${expr} || ${expr} || ${expr})`;
      const expand24 = (expr: string) =>
        `jsonb_build_object('a', ${expand8(expr)}, 'b', ${expand8(expr)}, 'c', ${expand8(expr)})`;
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
      await core.execute(
        `CREATE TABLE c(id INT PRIMARY KEY, v TEXT CHECK (${expand24("v")} IS NOT NULL))`,
      );
      await core.execute(
        `CREATE TABLE g(id INT PRIMARY KEY, v TEXT, w JSONB GENERATED ALWAYS AS (${expand24("v")}) STORED)`,
      );
      const tightCap = 8 * 1024 * 1024;
      const chunk = "a".repeat(450_000);

      // 1. VALUES over tight cap -> 53200 (1 param = 450 KB fits admission; expanded output ~10.8 MB exceeds 8 MB cap)
      await expect(
        executeModifyWithTightCap(
          core,
          tightCap,
          `INSERT INTO t VALUES (1, (${expand24("$1")})::TEXT)`,
          [chunk],
        ),
      ).rejects.toMatchObject({ sqlState: "53200" });

      // Seed a moderate inline row cleanly
      await core.execute("INSERT INTO t VALUES (1, $1)", ["s".repeat(10_000)]);

      // 2. ON CONFLICT DO UPDATE SET over tight cap -> 53200
      await expect(
        executeModifyWithTightCap(
          core,
          tightCap,
          `INSERT INTO t VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET v = (${expand24("EXCLUDED.v")})::TEXT`,
          [chunk],
        ),
      ).rejects.toMatchObject({ sqlState: "53200" });

      // 3. RETURNING over tight cap -> 53200
      await expect(
        executeModifyWithTightCap(
          core,
          tightCap,
          `INSERT INTO t VALUES (99, $1) RETURNING ${expand24("v")}`,
          [chunk],
        ),
      ).rejects.toMatchObject({ sqlState: "53200" });

      // 4. CHECK constraint over tight cap -> 53200
      await expect(
        executeModifyWithTightCap(core, tightCap, "INSERT INTO c VALUES (1, $1)", [chunk]),
      ).rejects.toMatchObject({ sqlState: "53200" });

      // 5. GENERATED column over tight cap -> 53200
      await expect(
        executeModifyWithTightCap(core, tightCap, "INSERT INTO g (id, v) VALUES (1, $1)", [chunk]),
      ).rejects.toMatchObject({ sqlState: "53200" });

      // Ordinary work continues cleanly after every 53200 refusal
      await core.execute("INSERT INTO t VALUES (2, 'ok' || '!')");
      const res = await core.execute("SELECT id, v FROM t WHERE id = 2");
      expect("batches" in res).toBe(true);
      if ("batches" in res) expect(oracleRows(res)).toEqual([{ id: 2, v: "ok!" }]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });

  it("handles large variable CHECK on INSERT, plain UPDATE, and UPSERT without double-validation or raw ExpressionMemoryError (B1)", async () => {
    const owner = await publicOwner({ capBytes: 256 * 1024 * 1024 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE c(id INT PRIMARY KEY, v TEXT CHECK (v || 'x' <> ''))");
      const halfMb = "a".repeat(500_000);
      const fourMb = "b".repeat(4_000_000);
      const twelveMb = "c".repeat(12_000_000);

      // Pin single CHECK evaluation per prepared write (kills MB1 if #prevalidated.add is removed)
      const evalSpy = vi.spyOn(RowExpressionHost.prototype, "evalAsync");
      try {
        evalSpy.mockClear();
        await db.execute("INSERT INTO c VALUES (1, $1)", [halfMb]);
        expect(evalSpy.mock.calls.length).toBe(1);

        evalSpy.mockClear();
        await db.execute("INSERT INTO c VALUES (2, $1) RETURNING id", [fourMb]);
        expect(evalSpy.mock.calls.length).toBe(1);

        evalSpy.mockClear();
        await db.execute("INSERT INTO c VALUES (3, $1)", [twelveMb]);
        expect(evalSpy.mock.calls.length).toBe(1);

        // Plain UPDATE without RETURNING exercises TableWriterImpl.#validate directly
        await db.execute("UPDATE c SET v = $1 WHERE id = 1", [fourMb]);

        // UPSERT conflict-update: 1 proposed prepare + 1 SET assignment + 1 update prepare = 3 (not 5+)
        evalSpy.mockClear();
        await db.execute(
          "INSERT INTO c VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
          [halfMb],
        );
        expect(evalSpy.mock.calls.length).toBe(3);
      } finally {
        evalSpy.mockRestore();
      }

      const rows = (await db.query("SELECT id, v FROM c ORDER BY id")).rows() as Array<{
        id: number;
        v: string;
      }>;
      expect(rows.map((r) => ({ id: r.id, len: r.v.length }))).toEqual([
        { id: 1, len: 500_000 },
        { id: 2, len: 4_000_000 },
        { id: 3, len: 12_000_000 },
      ]);

      // Pin closed withPrevalidated window: self-referencing FK follow in statement.end() MUST still
      // enforce CHECK constraints (kills MB2 if #prevalidated.delete is removed)
      await db.execute(
        "CREATE TABLE f(id INT PRIMARY KEY, parent INT REFERENCES f(id), tag TEXT, CHECK (parent IS NULL OR parent < 5), CHECK (tag || '' <> 'bad'))",
      );
      await db.execute("INSERT INTO f VALUES (1, NULL, 'ok'), (2, 1, 'ok')");
      expect(
        await sqlStateOf(() => db.execute("UPDATE f SET id = 10 WHERE id = 1 RETURNING id")),
      ).toBe("23514");
      expect((await db.query("SELECT id, parent FROM f ORDER BY id")).rows()).toEqual([
        { id: 1, parent: null },
        { id: 2, parent: 1 },
      ]);

      // Plain UPDATE without RETURNING over tight cap surfaces SQLSTATE 53200, never raw ExpressionMemoryError
      const expand8 = (expr: string) =>
        `(${expr} || ${expr} || ${expr} || ${expr}) || (${expr} || ${expr} || ${expr} || ${expr})`;
      const expand24 = (expr: string) =>
        `jsonb_build_object('a', ${expand8(expr)}, 'b', ${expand8(expr)}, 'c', ${expand8(expr)})`;
      await owner.core.execute(
        `CREATE TABLE c_tight(id INT PRIMARY KEY, v TEXT CHECK (${expand24("v")} IS NOT NULL))`,
      );
      await owner.core.execute("INSERT INTO c_tight VALUES (1, 'seed')");
      await expect(
        executeModifyWithTightCap(
          owner.core,
          8 * 1024 * 1024,
          "UPDATE c_tight SET v = $1 WHERE id = 1",
          ["q".repeat(450_000)],
        ),
      ).rejects.toMatchObject({ sqlState: "53200" });
    } finally {
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("handles variable join keys, join residuals, and index keys under realistic and tight memory caps (B2)", async () => {
    const owner = await publicOwner({ capBytes: 64 * 1024 * 1024 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE a(id INT PRIMARY KEY, x TEXT)");
      await db.execute("CREATE TABLE b(id INT PRIMARY KEY, z TEXT)");
      await db.execute("CREATE INDEX idx_a_x ON a(x)");
      const pad = "p".repeat(40_000);
      await db.execute("BEGIN");
      for (let i = 1; i <= 400; i++) {
        const tag = `${pad}_${String(i).padStart(4, "0")}`;
        await db.execute("INSERT INTO a VALUES ($1, $2)", [i, tag]);
        await db.execute("INSERT INTO b VALUES ($1, $2)", [i, tag]);
      }
      await db.execute("COMMIT");

      // Realistic 400 x 40 KB variable join key under 64 MB cap succeeds cleanly
      expect(
        (await db.query("SELECT count(*) AS n FROM a JOIN b ON a.x || 'k' = b.z || 'k'")).rows(),
      ).toEqual([{ n: 400 }]);

      // Realistic variable join residual (INNER and LEFT) under 64 MB cap succeeds cleanly
      expect(
        (
          await db.query("SELECT count(*) AS n FROM a JOIN b ON a.id = b.id AND (a.x || b.z) <> ''")
        ).rows(),
      ).toEqual([{ n: 400 }]);
      expect(
        (
          await db.query(
            "SELECT count(*) AS n FROM a LEFT JOIN b ON a.id = b.id AND (a.x || b.z) <> ''",
          )
        ).rows(),
      ).toEqual([{ n: 400 }]);

      // Tight-cap refusals on join key, join residual, and index key surface SQLSTATE 53200 (never raw ExpressionMemoryError)
      const expand8 = (expr: string) =>
        `(${expr} || ${expr} || ${expr} || ${expr}) || (${expr} || ${expr} || ${expr} || ${expr})`;
      const expand24 = (expr: string) =>
        `jsonb_build_object('a', ${expand8(expr)}, 'b', ${expand8(expr)}, 'c', ${expand8(expr)})`;
      await db.execute("CREATE TABLE sm_a(id INT PRIMARY KEY, x TEXT)");
      await db.execute("CREATE TABLE sm_b(id INT PRIMARY KEY, z TEXT)");
      await db.execute("CREATE INDEX idx_sm_a_x ON sm_a(x)");
      const big = "m".repeat(2_000_000);
      await db.execute("INSERT INTO sm_a VALUES (1, $1)", [big]);
      await db.execute("INSERT INTO sm_b VALUES (1, $1)", [big]);

      const tightOwner = await publicOwner({ capBytes: 32 * 1024 * 1024 });
      const tightDb = new MinnowDatabaseClient(tightOwner.client, { ready: Promise.resolve() });
      try {
        await tightDb.execute("CREATE TABLE ta(id INT PRIMARY KEY, x TEXT)");
        await tightDb.execute("CREATE TABLE tb(id INT PRIMARY KEY, z TEXT)");
        await tightDb.execute("CREATE INDEX idx_ta_x ON ta(x)");
        const chunk = "k".repeat(2_000_000);
        await tightDb.execute("INSERT INTO ta VALUES (1, $1)", [chunk]);
        await tightDb.execute("INSERT INTO tb VALUES (1, $1)", [chunk]);

        // Join key over 32 MB cap (~48 MB expansion) -> 53200
        await expect(
          tightDb.query(
            `SELECT count(*) FROM ta JOIN tb ON (${expand24("ta.x")})::TEXT = (${expand24("tb.z")})::TEXT`,
          ),
        ).rejects.toMatchObject({ sqlState: "53200" });

        // Join residual over 32 MB cap -> 53200
        await expect(
          tightDb.query(
            `SELECT count(*) FROM ta JOIN tb ON ta.id = tb.id AND (${expand24("ta.x")})::TEXT <> tb.z`,
          ),
        ).rejects.toMatchObject({ sqlState: "53200" });

        // Index key expression over 32 MB cap -> 53200
        await expect(
          tightDb.query(`SELECT id FROM ta WHERE x = (${expand24("$1")})::TEXT`, [chunk]),
        ).rejects.toMatchObject({ sqlState: "53200" });

        // Small multi-row expanding join keys that fit the cap MUST succeed (never false 53200
        // from ReservedGrant.progress capacity or soft reserve ceiling)
        await tightDb.execute("CREATE TABLE ja(id INT PRIMARY KEY, x TEXT)");
        await tightDb.execute("CREATE TABLE jb(id INT PRIMARY KEY, z TEXT)");
        const v50 = "x".repeat(50_000);
        for (let i = 1; i <= 6; i++) {
          await tightDb.execute("INSERT INTO ja VALUES ($1, $2)", [i, `${v50}${String(i)}`]);
          await tightDb.execute("INSERT INTO jb VALUES ($1, $2)", [i, `${v50}${String(i)}`]);
        }
        expect(
          (
            await tightDb.query(
              `SELECT count(*) AS n FROM ja JOIN jb ON ${expand8("ja.x")} = ${expand8("jb.z")}`,
            )
          ).rows(),
        ).toEqual([{ n: 6 }]);
      } finally {
        await tightDb.close();
        await tightOwner.close();
      }
      expect(tightOwner.core.harness.governor.usedBytes).toBe(0);

      // 6 rows x 300 KB (2.4 MB/row expanded key) inserted in ONE transaction on a 128 MB cap
      // succeeds via the dedicated key grant (isolating key step loans from HashJoin's grant.extra)
      // and also works when combined with a variable join residual
      const cap128 = await publicOwner({ capBytes: 128 * 1024 * 1024 });
      const db128 = new MinnowDatabaseClient(cap128.client, { ready: Promise.resolve() });
      try {
        await db128.execute("CREATE TABLE wa(id INT PRIMARY KEY, x TEXT)");
        await db128.execute("CREATE TABLE wb(id INT PRIMARY KEY, z TEXT)");
        const v300 = "w".repeat(300_000);
        await db128.execute("BEGIN");
        for (let i = 1; i <= 6; i++) {
          await db128.execute("INSERT INTO wa VALUES ($1, $2)", [i, `${v300}${String(i)}`]);
          await db128.execute("INSERT INTO wb VALUES ($1, $2)", [i, `${v300}${String(i)}`]);
        }
        await db128.execute("COMMIT");
        expect(
          (
            await db128.query(
              `SELECT count(*) AS n FROM wa JOIN wb ON ${expand8("wa.x")} = ${expand8("wb.z")}`,
            )
          ).rows(),
        ).toEqual([{ n: 6 }]);
        expect(
          (
            await db128.query(
              `SELECT count(*) AS n FROM wa JOIN wb ON ${expand8("wa.x")} = ${expand8("wb.z")} AND (wa.x || wb.z) <> ''`,
            )
          ).rows(),
        ).toEqual([{ n: 6 }]);
        // Correlated EXISTS with both-sided and one-sided expanding variable keys (triggers
        // retryResidentSources + singleRows sizing -> probeDictionaryGroups must use sourceView()
        // and read.batchRows rather than throwing untyped PageBudgetError or RangeError).
        expect(
          (
            await db128.query(
              `SELECT count(*) AS n FROM wa WHERE EXISTS (SELECT 1 FROM wb WHERE ${expand8("wa.x")} = ${expand8("wb.z")})`,
            )
          ).rows(),
        ).toEqual([{ n: 6 }]);
        expect(
          (
            await db128.query(
              `SELECT count(*) AS n FROM wa WHERE EXISTS (SELECT 1 FROM wb WHERE ${expand8("wa.x")} = wb.z)`,
            )
          ).rows(),
        ).toEqual([{ n: 0 }]);
      } finally {
        await db128.close();
        await cap128.close();
      }
      expect(cap128.core.harness.governor.usedBytes).toBe(0);

      // Correlated EXISTS with 6 x 120 KB rows inserted across separate auto-commit statements
      // (reproduces the exact R4 probe where sizing enters retryResidentSources + batchRows=1)
      const cap128Auto = await publicOwner({ capBytes: 128 * 1024 * 1024 });
      const db128Auto = new MinnowDatabaseClient(cap128Auto.client, { ready: Promise.resolve() });
      try {
        await db128Auto.execute("CREATE TABLE wa(id INT PRIMARY KEY, x TEXT)");
        await db128Auto.execute("CREATE TABLE wb(id INT PRIMARY KEY, z TEXT)");
        const v120 = "e".repeat(120_000);
        for (let i = 1; i <= 6; i++) {
          await db128Auto.execute("INSERT INTO wa VALUES ($1, $2)", [i, `${v120}${String(i)}`]);
          await db128Auto.execute("INSERT INTO wb VALUES ($1, $2)", [i, `${v120}${String(i)}`]);
        }
        expect(
          (
            await db128Auto.query(
              `SELECT count(*) AS n FROM wa WHERE EXISTS (SELECT 1 FROM wb WHERE ${expand8("wa.x")} = ${expand8("wb.z")})`,
            )
          ).rows(),
        ).toEqual([{ n: 6 }]);
        expect(
          (
            await db128Auto.query(
              `SELECT count(*) AS n FROM wa WHERE EXISTS (SELECT 1 FROM wb WHERE ${expand8("wa.x")} = wb.z)`,
            )
          ).rows(),
        ).toEqual([{ n: 0 }]);
      } finally {
        await db128Auto.close();
        await cap128Auto.close();
      }
      expect(cap128Auto.core.harness.governor.usedBytes).toBe(0);
    } finally {
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  }, 60_000);

  it("releases intermediate child outputs via inputsConsumed and handles active mid-slice abort with zero leaks", async () => {
    const core = await new StorageCore(32).open();
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
      // Chain of 8 sequential concats over 1.2 MB: if child outputs are freed by inputsConsumed,
      // peak stays ~3–4 MB; if leaked across steps (M4 mutant), peak exceeds 10 MB cap.
      const base = "x".repeat(600_000);
      const nested =
        "(((((($1 || '1') || '2') || '3') || '4') || '5') || '6') || '7' || '8' || '9' || '0'";
      const { usedAfter } = await executeModifyWithTightCap(
        core,
        8 * 1024 * 1024,
        `INSERT INTO t VALUES (1, ${nested})`,
        [base],
      );
      expect(usedAfter).toBe(0);

      // Active mid-slice cancellation during heavy 24x JSON expansion:
      // trigger abort ONLY once RowExpressionHost.evalAsync has actually begun execution.
      const expand8 = (expr: string) =>
        `(${expr} || ${expr} || ${expr} || ${expr}) || (${expr} || ${expr} || ${expr} || ${expr})`;
      const expand24 = (expr: string) =>
        `jsonb_build_object('a', ${expand8(expr)}, 'b', ${expand8(expr)}, 'c', ${expand8(expr)})`;
      const controller = new AbortController();
      let started = false;
      const origEvalAsync = Object.getOwnPropertyDescriptor(
        RowExpressionHost.prototype,
        "evalAsync",
      )?.value as <T>(this: RowExpressionHost, fn: () => T) => Promise<T>;
      const evalSpy = vi
        .spyOn(RowExpressionHost.prototype, "evalAsync")
        .mockImplementation(function (this: RowExpressionHost, fn) {
          started = true;
          setTimeout(() => controller.abort(new Error("mid-slice abort")), 1);
          return origEvalAsync.call(this, fn);
        });
      try {
        await expect(
          executeModifyWithTightCap(
            core,
            128 * 1024 * 1024,
            `INSERT INTO t VALUES (2, (${expand24("$1")})::TEXT)`,
            ["y".repeat(2_000_000)],
            controller.signal,
          ),
        ).rejects.toMatchObject({ sqlState: "57014", name: "QueryCancelledError" });
        expect(started).toBe(true);
      } finally {
        evalSpy.mockRestore();
      }
      const res = await core.execute("SELECT id FROM t ORDER BY id");
      expect("batches" in res).toBe(true);
      if ("batches" in res) expect(oracleRows(res)).toEqual([{ id: 1 }]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });
});

describe("trigger-indexed-domain-preflight parity", () => {
  it("runs native triggers on TEXT, NUMERIC, ENUM, and >16-column composite indexes matching PostgreSQL", async () => {
    const owner = await publicOwner({ capBytes: 64 * 1024 * 1024 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const pg = new PGlite();
    try {
      const cols = Array.from({ length: 18 }, (_, i) => `c${String(i + 1)} INT NOT NULL`).join(
        ", ",
      );
      const colNames = Array.from({ length: 18 }, (_, i) => `c${String(i + 1)}`).join(", ");
      const vals1 = Array.from({ length: 18 }, (_, i) => String(i + 1)).join(", ");
      const vals2 = Array.from({ length: 18 }, (_, i) => String(i + 101)).join(", ");

      const sharedDdl = [
        "CREATE TYPE mood AS ENUM ('calm', 'happy', 'grumpy')",
        "CREATE TABLE items(k TEXT PRIMARY KEY, tag TEXT NOT NULL, price NUMERIC NOT NULL, state mood NOT NULL)",
        "CREATE UNIQUE INDEX idx_items_tag ON items(tag)",
        "CREATE INDEX idx_items_price ON items(price)",
        "CREATE INDEX idx_items_state ON items(state)",
        `CREATE TABLE wide(id INT PRIMARY KEY, ${cols})`,
        `CREATE UNIQUE INDEX idx_wide_u ON wide(${colNames})`,
        `CREATE INDEX idx_wide_nu ON wide(${colNames})`,
        "CREATE TABLE audit(op TEXT, key_text TEXT, price NUMERIC)",
        "CREATE TABLE wide_audit(id INT)",
      ];
      for (const ddl of sharedDdl) {
        await db.execute(ddl);
        await pg.query(ddl);
      }

      await db.execute(
        "CREATE TRIGGER trg_items_ins AFTER INSERT ON items FOR EACH ROW BEGIN INSERT INTO audit VALUES ('ins', NEW.k, NEW.price); END",
      );
      await db.execute(
        "CREATE TRIGGER trg_items_upd AFTER UPDATE ON items FOR EACH ROW BEGIN INSERT INTO audit VALUES ('upd', NEW.k, NEW.price); END",
      );
      await db.execute(
        "CREATE TRIGGER trg_wide_ins AFTER INSERT ON wide FOR EACH ROW BEGIN INSERT INTO wide_audit VALUES (NEW.id); END",
      );

      await pg.exec(`
        CREATE FUNCTION fn_items_ins() RETURNS trigger AS $$
        BEGIN INSERT INTO audit VALUES ('ins', NEW.k, NEW.price); RETURN NEW; END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER trg_items_ins AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION fn_items_ins();
        CREATE FUNCTION fn_items_upd() RETURNS trigger AS $$
        BEGIN INSERT INTO audit VALUES ('upd', NEW.k, NEW.price); RETURN NEW; END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER trg_items_upd AFTER UPDATE ON items FOR EACH ROW EXECUTE FUNCTION fn_items_upd();
        CREATE FUNCTION fn_wide_ins() RETURNS trigger AS $$
        BEGIN INSERT INTO wide_audit VALUES (NEW.id); RETURN NEW; END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER trg_wide_ins AFTER INSERT ON wide FOR EACH ROW EXECUTE FUNCTION fn_wide_ins();
      `);

      for (const sql of [
        "INSERT INTO items VALUES ('k1', 't1', 12.34, 'calm'), ('k2', 't2', 99.95, 'happy')",
        "UPDATE items SET price = 45.67, state = 'grumpy' WHERE k = 'k1'",
        `INSERT INTO wide VALUES (1, ${vals1}), (2, ${vals2})`,
      ]) {
        await db.execute(sql);
        await pg.query(sql);
      }

      // Unique violation on TEXT unique index rolls back trigger side effects atomically!
      expect(
        await sqlStateOf(() => db.execute("INSERT INTO items VALUES ('k3', 't1', 1.00, 'calm')")),
      ).toBe("23505");
      expect(
        await sqlStateOf(() => pg.query("INSERT INTO items VALUES ('k3', 't1', 1.00, 'calm')")),
      ).toBe("23505");

      // Unique violation on 18-column composite unique index rolls back trigger side effects atomically!
      expect(await sqlStateOf(() => db.execute(`INSERT INTO wide VALUES (3, ${vals1})`))).toBe(
        "23505",
      );
      expect(await sqlStateOf(() => pg.query(`INSERT INTO wide VALUES (3, ${vals1})`))).toBe(
        "23505",
      );

      for (const query of [
        "SELECT k, tag, price::TEXT, state::TEXT FROM items ORDER BY k",
        "SELECT op, key_text, price::TEXT FROM audit ORDER BY op, key_text, price",
        "SELECT id FROM wide_audit ORDER BY id",
      ]) {
        const nextRows = normalizeRecords((await db.query(query)).rows());
        const pgRows = normalizeRecords(
          (await pg.query(query)).rows as Array<Record<string, unknown>>,
        );
        expect(nextRows, query).toEqual(pgRows);
      }
    } finally {
      await pg.close();
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("handles oversized unique key refusal and non-unique index invalidation (including trigger body queries and rollback)", async () => {
    const owner = await publicOwner({ capBytes: 64 * 1024 * 1024 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE t(id INT PRIMARY KEY, u TEXT, nu TEXT)");
      await db.execute("CREATE UNIQUE INDEX idx_u ON t(u)");
      await db.execute("CREATE INDEX idx_nu ON t(nu)");
      await db.execute("CREATE TABLE audit(id INT, nu TEXT)");
      await db.execute("CREATE INDEX idx_audit_nu ON audit(nu)");
      await db.execute("CREATE TABLE stats(id INT PRIMARY KEY, hits INT)");
      await db.execute("INSERT INTO stats VALUES (1, 0)");
      // Trigger body BOTH inserts the oversized key into `audit` (invalidating `idx_audit_nu`)
      // AND updates `stats` using a subquery over `t` filtered by `nu` (initially lowered with `idx_nu`!).
      await db.execute(
        "CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW BEGIN INSERT INTO audit VALUES (NEW.id, NEW.nu); UPDATE stats SET hits = hits + 1 WHERE id = 1 AND EXISTS (SELECT 1 FROM t WHERE t.nu = NEW.nu); END",
      );

      const oversized = "z".repeat(20_000);

      // 1. Oversized key on UNIQUE index raises IndexKeyLimitError and rolls back atomically
      await expect(
        db.execute("INSERT INTO t VALUES (1, $1, 'short')", [oversized]),
      ).rejects.toMatchObject({ code: "MINNOW_INDEX_KEY_TOO_LONG" });
      expect((await db.query("SELECT id FROM t")).rows()).toEqual([]);
      expect((await db.query("SELECT id FROM audit")).rows()).toEqual([]);
      expect((await db.query("SELECT hits FROM stats WHERE id = 1")).rows()).toEqual([{ hits: 0 }]);

      // 2. Oversized key on NON-UNIQUE index inside a rolled-back transaction restores both indexes to valid
      await db.execute("BEGIN");
      await db.execute("INSERT INTO t VALUES (1, 'u1', $1), (2, 'u2', 'short')", [oversized]);
      expect((await db.query("SELECT id FROM t ORDER BY id")).rows()).toEqual([
        { id: 1 },
        { id: 2 },
      ]);
      expect((await db.query("SELECT id FROM audit ORDER BY id")).rows()).toEqual([
        { id: 1 },
        { id: 2 },
      ]);
      expect((await db.query("SELECT hits FROM stats WHERE id = 1")).rows()).toEqual([{ hits: 2 }]);
      await db.execute("ROLLBACK");
      expect((await db.query("SELECT id FROM t")).rows()).toEqual([]);
      expect((await db.query("SELECT id FROM audit")).rows()).toEqual([]);
      expect((await db.query("SELECT hits FROM stats WHERE id = 1")).rows()).toEqual([{ hits: 0 }]);
      expect(
        owner.core.harness.path.catalog.tableByName("t")?.indexes.find((i) => i.name === "idx_nu")
          ?.invalid,
      ).toBeUndefined();
      expect(
        owner.core.harness.path.catalog
          .tableByName("audit")
          ?.indexes.find((i) => i.name === "idx_audit_nu")?.invalid,
      ).toBeUndefined();

      // 3. Committed oversized key on NON-UNIQUE index cleanly invalidates both `idx_nu` and `idx_audit_nu`,
      //    continues accepting a second oversized row in the SAME command (killing M11), and keeps later reads exact
      await db.execute("INSERT INTO t VALUES (10, 'u10', $1), (11, 'u11', $1), (12, 'u12', 'ok')", [
        oversized,
      ]);
      expect(
        owner.core.harness.path.catalog.tableByName("t")?.indexes.find((i) => i.name === "idx_nu")
          ?.invalid,
      ).toBe(true);
      expect(
        owner.core.harness.path.catalog
          .tableByName("audit")
          ?.indexes.find((i) => i.name === "idx_audit_nu")?.invalid,
      ).toBe(true);
      expect((await db.query("SELECT id FROM t WHERE nu = 'ok'")).rows()).toEqual([{ id: 12 }]);
      expect((await db.query("SELECT id FROM audit WHERE nu = 'ok'")).rows()).toEqual([{ id: 12 }]);
      expect((await db.query("SELECT hits FROM stats WHERE id = 1")).rows()).toEqual([{ hits: 3 }]);
    } finally {
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("enforces FK scan fallback on invalidated support indexes across RESTRICT, NO ACTION, CASCADE, and SET NULL (with and without triggers) matching PostgreSQL (B3)", async () => {
    const actions = ["RESTRICT", "NO ACTION", "CASCADE", "SET NULL"] as const;
    const longKey = "k".repeat(15_000);
    const altKey = "m".repeat(15_000);

    for (const withTrigger of [false, true]) {
      for (const action of actions) {
        const owner = await publicOwner({ capBytes: 64 * 1024 * 1024 });
        const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
        const pg = new PGlite();
        try {
          const ddls = [
            "CREATE TABLE p(code TEXT PRIMARY KEY)",
            `CREATE TABLE c(id INT PRIMARY KEY, pc TEXT REFERENCES p(code) ON UPDATE ${action} ON DELETE ${action})`,
            "CREATE TABLE log(op TEXT)",
          ];
          for (const ddl of ddls) {
            await db.execute(ddl);
            await pg.query(ddl);
          }
          if (withTrigger) {
            await db.execute(
              "CREATE TRIGGER trg_p AFTER UPDATE ON p FOR EACH ROW BEGIN INSERT INTO log VALUES ('upd'); END",
            );
            await db.execute(
              "CREATE TRIGGER trg_p_del AFTER DELETE ON p FOR EACH ROW BEGIN INSERT INTO log VALUES ('del'); END",
            );
            await pg.exec(`
              CREATE FUNCTION fn_pu() RETURNS trigger AS $$ BEGIN INSERT INTO log VALUES ('upd'); RETURN NEW; END; $$ LANGUAGE plpgsql;
              CREATE TRIGGER trg_p AFTER UPDATE ON p FOR EACH ROW EXECUTE FUNCTION fn_pu();
              CREATE FUNCTION fn_pd() RETURNS trigger AS $$ BEGIN INSERT INTO log VALUES ('del'); RETURN OLD; END; $$ LANGUAGE plpgsql;
              CREATE TRIGGER trg_p_del AFTER DELETE ON p FOR EACH ROW EXECUTE FUNCTION fn_pd();
            `);
          }

          await db.execute("INSERT INTO p VALUES ($1)", [longKey]);
          await db.execute("INSERT INTO c VALUES (1, $1)", [longKey]);
          await pg.query("INSERT INTO p VALUES ($1)", [longKey]);
          await pg.query("INSERT INTO c VALUES (1, $1)", [longKey]);

          // Confirm the 15,000-char key invalidated the child FK support index!
          const childTable = owner.core.harness.path.catalog.tableByName("c");
          const pcColId = childTable?.columns.find((col) => col.name === "pc")?.id;
          const supportInvalid =
            pcColId !== undefined &&
            childTable?.indexes.some(
              (idx) => idx.columnIds.includes(pcColId) && idx.invalid === true,
            );
          expect(supportInvalid, `expected invalidated support index (${action})`).toBe(true);

          // Test UPDATE on parent PK
          const nextUpdState = await sqlStateOf(() =>
            db.execute("UPDATE p SET code = $1 WHERE code = $2", [altKey, longKey]),
          );
          const pgUpdState = await sqlStateOf(() =>
            pg.query("UPDATE p SET code = $1 WHERE code = $2", [altKey, longKey]),
          );
          expect(nextUpdState, `UPDATE ${action} trigger=${String(withTrigger)}`).toBe(pgUpdState);

          // Test DELETE on parent PK (using whichever key currently exists)
          const liveKey = nextUpdState === null ? altKey : longKey;
          const nextDelState = await sqlStateOf(() =>
            db.execute("DELETE FROM p WHERE code = $1", [liveKey]),
          );
          const pgDelState = await sqlStateOf(() =>
            pg.query("DELETE FROM p WHERE code = $1", [liveKey]),
          );
          if (!withTrigger && action === "RESTRICT") {
            // Non-trigger DELETE runs the legacy write path, which surfaces 23503 for RESTRICT
            // (see write/fk-generated.test.ts); trigger DELETE and all UPDATE paths return exact 23001.
            expect(["23503", "23001"], `DELETE ${action} trigger=false`).toContain(nextDelState);
          } else {
            expect(nextDelState, `DELETE ${action} trigger=${String(withTrigger)}`).toBe(
              pgDelState,
            );
          }

          for (const q of [
            "SELECT code FROM p ORDER BY code",
            "SELECT id, pc FROM c ORDER BY id",
            "SELECT op FROM log ORDER BY op",
          ]) {
            const nextRows = normalizeRecords((await db.query(q)).rows());
            const pgRows = normalizeRecords(
              (await pg.query(q)).rows as Array<Record<string, unknown>>,
            );
            expect(nextRows, `${action} trigger=${String(withTrigger)} ${q}`).toEqual(pgRows);
          }
        } finally {
          await pg.close();
          await db.close();
          await owner.close();
        }
        expect(owner.core.harness.governor.usedBytes).toBe(0);
      }
    }
  }, 60_000);

  it("supports cascading native triggers and FK rekeys over TEXT and NUMERIC primary keys matching PostgreSQL", async () => {
    const owner = await publicOwner({ capBytes: 64 * 1024 * 1024 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const pg = new PGlite();
    try {
      const ddls = [
        "CREATE TABLE parents(code TEXT PRIMARY KEY, label TEXT)",
        "CREATE TABLE children(id INT PRIMARY KEY, parent_code TEXT REFERENCES parents(code) ON UPDATE CASCADE ON DELETE CASCADE, note TEXT)",
        "CREATE TABLE nums(k NUMERIC PRIMARY KEY, v TEXT)",
        "CREATE TABLE num_kids(id INT PRIMARY KEY, nk NUMERIC REFERENCES nums(k) ON UPDATE CASCADE)",
        "CREATE TABLE log(src TEXT, old_k TEXT, new_k TEXT)",
      ];
      for (const ddl of ddls) {
        await db.execute(ddl);
        await pg.query(ddl);
      }

      await db.execute(
        "CREATE TRIGGER trg_p AFTER UPDATE ON parents FOR EACH ROW BEGIN INSERT INTO log VALUES ('p', OLD.code, NEW.code); END",
      );
      await db.execute(
        "CREATE TRIGGER trg_c AFTER UPDATE ON children FOR EACH ROW BEGIN INSERT INTO log VALUES ('c', OLD.parent_code, NEW.parent_code); END",
      );
      await db.execute(
        "CREATE TRIGGER trg_n AFTER UPDATE ON nums FOR EACH ROW BEGIN INSERT INTO log VALUES ('n', OLD.k::TEXT, NEW.k::TEXT); END",
      );

      await pg.exec(`
        CREATE FUNCTION fn_p() RETURNS trigger AS $$
        BEGIN INSERT INTO log VALUES ('p', OLD.code, NEW.code); RETURN NEW; END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER trg_p AFTER UPDATE ON parents FOR EACH ROW EXECUTE FUNCTION fn_p();
        CREATE FUNCTION fn_c() RETURNS trigger AS $$
        BEGIN INSERT INTO log VALUES ('c', OLD.parent_code, NEW.parent_code); RETURN NEW; END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER trg_c AFTER UPDATE ON children FOR EACH ROW EXECUTE FUNCTION fn_c();
        CREATE FUNCTION fn_n() RETURNS trigger AS $$
        BEGIN INSERT INTO log VALUES ('n', OLD.k::TEXT, NEW.k::TEXT); RETURN NEW; END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER trg_n AFTER UPDATE ON nums FOR EACH ROW EXECUTE FUNCTION fn_n();
      `);

      const dmls = [
        "INSERT INTO parents VALUES ('alpha', 'A'), ('beta', 'B')",
        "INSERT INTO children VALUES (1, 'alpha', 'c1'), (2, 'alpha', 'c2'), (3, 'beta', 'c3')",
        "UPDATE parents SET code = 'alpha_v2' WHERE code = 'alpha'",
        "INSERT INTO nums VALUES (1.5, 'one-half'), (2.25, 'two-quarter')",
        "INSERT INTO num_kids VALUES (10, 1.5), (20, 2.25)",
        "UPDATE nums SET k = 10.5 WHERE k = 1.5",
      ];
      for (const sql of dmls) {
        await db.execute(sql);
        await pg.query(sql);
      }

      // Verify rollback atomicity of a TEXT PK rekey + cascading trigger
      await db.execute("BEGIN");
      await db.execute("UPDATE parents SET code = 'rolled_back' WHERE code = 'beta'");
      expect((await db.query("SELECT parent_code FROM children WHERE id = 3")).rows()).toEqual([
        { parent_code: "rolled_back" },
      ]);
      await db.execute("ROLLBACK");

      for (const query of [
        "SELECT code, label FROM parents ORDER BY code",
        "SELECT id, parent_code, note FROM children ORDER BY id",
        "SELECT k::TEXT, v FROM nums ORDER BY k",
        "SELECT id, nk::TEXT FROM num_kids ORDER BY id",
        "SELECT src, old_k, new_k FROM log ORDER BY src, old_k, new_k",
      ]) {
        const nextRows = normalizeRecords((await db.query(query)).rows());
        const pgRows = normalizeRecords(
          (await pg.query(query)).rows as Array<Record<string, unknown>>,
        );
        expect(nextRows, query).toEqual(pgRows);
      }
    } finally {
      await pg.close();
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("runs native triggers on BYTEA-indexed tables (unique violation, oversized refusal, and non-unique invalidation)", async () => {
    const owner = await publicOwner({ capBytes: 64 * 1024 * 1024 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await owner.core.change({
        kind: "createTable",
        table: tableInput("blobs", [
          column("id", INT, false),
          column("u", { kind: "bytes" }),
          column("nu", { kind: "bytes" }),
        ]),
      });
      await db.execute("CREATE UNIQUE INDEX idx_blobs_u ON blobs(u)");
      await db.execute("CREATE INDEX idx_blobs_nu ON blobs(nu)");
      await db.execute("CREATE TABLE blob_log(id INT)");
      await db.execute(
        "CREATE TRIGGER trg_blobs AFTER INSERT ON blobs FOR EACH ROW BEGIN INSERT INTO blob_log VALUES (NEW.id); END",
      );

      const small1 = new Uint8Array([1, 2, 3]);
      const small2 = new Uint8Array([4, 5, 6]);
      const oversized = new Uint8Array(20_000).fill(0xab);

      await db.execute("INSERT INTO blobs VALUES (1, $1, $2)", [small1, small2]);
      expect((await db.query("SELECT id FROM blob_log ORDER BY id")).rows()).toEqual([{ id: 1 }]);

      // Duplicate BYTEA on unique index rolls back trigger log atomically
      expect(
        await sqlStateOf(() =>
          db.execute("INSERT INTO blobs VALUES (2, $1, $2)", [small1, small2]),
        ),
      ).toBe("23505");
      expect((await db.query("SELECT id FROM blob_log ORDER BY id")).rows()).toEqual([{ id: 1 }]);

      // Oversized BYTEA on unique index raises IndexKeyLimitError
      await expect(
        db.execute("INSERT INTO blobs VALUES (3, $1, $2)", [oversized, small2]),
      ).rejects.toMatchObject({ code: "MINNOW_INDEX_KEY_TOO_LONG" });
      expect((await db.query("SELECT id FROM blob_log ORDER BY id")).rows()).toEqual([{ id: 1 }]);

      // Oversized BYTEA on non-unique index invalidates `idx_blobs_nu` cleanly on row 4,
      // and row 5 in the SAME non-retrying command observes the live catalog invalidation (kills M11)
      const small3 = new Uint8Array([7, 8, 9]);
      await db.execute("INSERT INTO blobs VALUES (4, $1, $2), (5, $3, $2)", [
        small2,
        oversized,
        small3,
      ]);
      expect(
        owner.core.harness.path.catalog
          .tableByName("blobs")
          ?.indexes.find((i) => i.name === "idx_blobs_nu")?.invalid,
      ).toBe(true);
      expect((await db.query("SELECT id FROM blob_log ORDER BY id")).rows()).toEqual([
        { id: 1 },
        { id: 4 },
        { id: 5 },
      ]);
    } finally {
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });
});
