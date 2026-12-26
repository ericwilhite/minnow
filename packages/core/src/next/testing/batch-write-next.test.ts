/**
 * End-to-end tests for typed batch CRUD (`MinnowDatabaseClient.insert/upsert/update/delete` ->
 * `OwnerServer` -> `ComposedSession.write` -> IR `input` relation `BatchInputSource`).
 *
 * Covers PGlite parity across all four operations, all SQL column types (including BYTEA via
 * catalog DDL, >2^53 BIGINT & NUMERIC, temporal, UUID, JSON/JSONB, ENUM, ARRAY, NULLs), columnar
 * typed arrays with validity bitmaps, `ignoreConflicts`, `returning` (subset & `*`), empty
 * batches, explicit transactions & savepoints, read-only refusal (`25006`), defaults/generated/
 * CHECK/FK/triggers/FTS, malformed wire input validation, memory-cap refusal (`53200`) with
 * `governor.usedBytes === 0`, mid-flight cancel (`57014`) with `usedBytes === 0`, and lock-free
 * concurrent reads beside multi-batch writes.
 */
import { PGlite } from "@electric-sql/pglite";
import { describe, expect, it } from "vitest";
import { ftsDef } from "../access/fts-def.js";
import { createExecutor } from "../exec/create.js";
import { EXECUTOR_COSTS } from "../exec/executor.js";
import { directChunkReads } from "../exec/scan.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ProtocolClient } from "../owner/client.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { column, INT, rules, tableInput } from "../write/test-support.js";
import { raw } from "./owner-harness.js";
import { publicOwner } from "./public-owner.test.fixture.js";

function sqlStateOf(error: unknown): string | null {
  if (typeof error === "object" && error !== null) {
    if ("sqlState" in error && typeof error.sqlState === "string") return error.sqlState;
    if ("code" in error && typeof error.code === "string") return error.code;
  }
  return null;
}

async function expectSqlState(fn: () => Promise<unknown>, expected: string): Promise<unknown> {
  try {
    await fn();
  } catch (error) {
    expect(sqlStateOf(error), `Unexpected error: ${String(error)}`).toBe(expected);
    return error;
  }
  throw new Error(`Expected SQLSTATE ${expected}, but promise resolved`);
}

function normalizeForPg(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Uint8Array) return Array.from(value);
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map(normalizeForPg);
  if (typeof value === "object") return JSON.stringify(value);
  return value;
}

function makeValidityBytes(flags: readonly boolean[]): Uint8Array {
  const bytes = new Uint8Array(Math.ceil(flags.length / 8));
  for (let i = 0; i < flags.length; i++) {
    if (flags[i]) bytes[i >>> 3] = (bytes[i >>> 3] ?? 0) | (1 << (i & 7));
  }
  return bytes;
}

describe("next/ typed batch CRUD (ComposedSession.write + IR input)", () => {
  it("matches PGlite across insert, ignoreConflicts, upsert, update, delete with returning", async () => {
    const owner = await publicOwner({ planCacheBytes: 0 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const pg = new PGlite();
    try {
      const ddl = `
        CREATE TABLE items (
          id INTEGER PRIMARY KEY,
          sku TEXT NOT NULL UNIQUE,
          qty INTEGER NOT NULL DEFAULT 1,
          price NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
          total NUMERIC(14, 2) GENERATED ALWAYS AS (qty * price) STORED,
          note TEXT
        )
      `;
      await db.execute(ddl);
      await pg.exec(ddl);

      // 1. Batch insert with defaults, generated columns, and RETURNING subset
      const insRes = await db.insert(
        "items",
        [
          { id: 1, sku: "A-1", qty: 2, price: "10.50", note: "first" },
          { id: 2, sku: "B-2", qty: 3, price: "20.00", note: null },
          { id: 3, sku: "C-3", qty: 4, price: "5.25", note: "third" },
        ],
        { returning: ["id", "sku", "total", "note"] },
      );
      const pgIns = await pg.query(
        `INSERT INTO items (id, sku, qty, price, note) VALUES
          (1, 'A-1', 2, 10.50, 'first'),
          (2, 'B-2', 3, 20.00, NULL),
          (3, 'C-3', 4, 5.25, 'third')
         RETURNING id, sku, total, note`,
      );
      expect(insRes.command).toBe("INSERT");
      expect(insRes.affectedRows).toBe(3);
      expect(insRes.rowCount).toBe(3);
      expect(insRes.columns.map((c) => c.name)).toEqual(["id", "sku", "total", "note"]);
      expect(insRes.rows()).toEqual(pgIns.rows);

      // 2. Insert duplicate without ignoreConflicts -> 23505 and atomic rollback of entire batch
      await expectSqlState(
        () =>
          db.insert("items", [
            { id: 99, sku: "Z-99", qty: 1, price: "1.00" },
            { id: 1, sku: "DUP-PK", qty: 1, price: "1.00" },
          ]),
        "23505",
      );
      expect((await db.query("SELECT id FROM items WHERE id = 99")).rowCount).toBe(0);

      // 3. Insert with ignoreConflicts: true skips PK AND secondary UNIQUE conflicts
      const ignRes = await db.insert(
        "items",
        [
          { id: 1, sku: "X-1", price: "1.00" }, // PK conflict
          { id: 4, sku: "B-2", price: "2.00" }, // UNIQUE sku conflict
          { id: 5, sku: "E-5", price: "7.50" }, // clean insert (uses DEFAULT qty = 1)
        ],
        { ignoreConflicts: true, returning: ["id", "sku", "qty", "total"] },
      );
      const pgIgn = await pg.query(
        `INSERT INTO items (id, sku, price) VALUES
          (1, 'X-1', 1.00),
          (4, 'B-2', 2.00),
          (5, 'E-5', 7.50)
         ON CONFLICT DO NOTHING
         RETURNING id, sku, qty, total`,
      );
      expect(ignRes.affectedRows).toBe(1);
      expect(ignRes.rows()).toEqual(pgIgn.rows);

      // 4. Upsert updates existing PK rows (preserving omitted columns, recomputing generated) & inserts new
      const upsRes = await db.upsert(
        "items",
        [
          { id: 2, sku: "B-2", qty: 10, price: "15.00" }, // updates existing row 2 (note stays NULL)
          { id: 6, sku: "F-6", qty: 2, price: "30.00" }, // inserts new row 6
        ],
        { returning: ["*"] },
      );
      const pgUps = await pg.query(
        `INSERT INTO items (id, sku, qty, price) VALUES
          (2, 'B-2', 10, 15.00),
          (6, 'F-6', 2, 30.00)
         ON CONFLICT (id) DO UPDATE SET sku = EXCLUDED.sku, qty = EXCLUDED.qty, price = EXCLUDED.price
         RETURNING *`,
      );
      expect(upsRes.command).toBe("INSERT");
      expect(upsRes.affectedRows).toBe(2);
      expect(upsRes.rows()).toEqual(pgUps.rows);

      // 5. Batch update by PK (includes non-existent key, NULL key, generated recompute, returning)
      const updRes = await db.update(
        "items",
        [
          { id: 1, qty: 5, note: "updated-1" },
          { id: 3, qty: 8, note: null },
          { id: 999, qty: 1, note: "missing" },
          { id: null, qty: 1, note: "null-pk" },
        ],
        { returning: ["id", "qty", "total", "note"] },
      );
      const pgUpd = await pg.query(
        `UPDATE items SET qty = v.qty, note = v.note
         FROM (VALUES (1, 5, 'updated-1'), (3, 8, NULL), (999, 1, 'missing'), (NULL::int, 1, 'null-pk'))
           AS v(id, qty, note)
         WHERE items.id = v.id
         RETURNING items.id, items.qty, items.total, items.note`,
      );
      expect(updRes.command).toBe("UPDATE");
      expect(updRes.affectedRows).toBe(2);
      expect(updRes.rows().sort((a, b) => Number(a.id) - Number(b.id))).toEqual(
        (pgUpd.rows as Array<Record<string, unknown>>).sort((a, b) => Number(a.id) - Number(b.id)),
      );

      // 6. Batch delete by PK (with returning, missing key, NULL key)
      const delRes = await db.delete("items", [{ id: 3 }, { id: 5 }, { id: 999 }, { id: null }], {
        returning: ["id", "sku", "total"],
      });
      const pgDel = await pg.query(
        `DELETE FROM items
         USING (VALUES (3), (5), (999), (NULL::int)) AS v(id)
         WHERE items.id = v.id
         RETURNING items.id, items.sku, items.total`,
      );
      expect(delRes.command).toBe("DELETE");
      expect(delRes.affectedRows).toBe(2);
      expect(delRes.rows().sort((a, b) => Number(a.id) - Number(b.id))).toEqual(
        (pgDel.rows as Array<Record<string, unknown>>).sort((a, b) => Number(a.id) - Number(b.id)),
      );

      // 7. Final table state matches PGlite row-for-row
      const nextFinal = (await db.query("SELECT * FROM items ORDER BY id")).rows();
      const pgFinal = (await pg.query("SELECT * FROM items ORDER BY id")).rows;
      expect(nextFinal).toEqual(pgFinal);
    } finally {
      await db.close();
      await owner.close();
      await pg.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("supports all core SQL types, BYTEA, >2^53 bigint/numeric, NULLs, and columnar typed arrays with validity", async () => {
    const owner = await publicOwner({ planCacheBytes: 0 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const pg = new PGlite();
    try {
      const ddl = `
        CREATE TYPE mood AS ENUM ('happy', 'neutral', 'sad');
        CREATE TABLE all_types (
          id INTEGER PRIMARY KEY,
          i2 SMALLINT,
          i8 BIGINT,
          f4 REAL,
          f8 DOUBLE PRECISION,
          b BOOLEAN,
          t TEXT,
          vc VARCHAR(10),
          num NUMERIC(28, 6),
          num_free NUMERIC,
          d DATE,
          tm TIME,
          ts TIMESTAMP,
          tstz TIMESTAMPTZ,
          iv INTERVAL,
          u UUID,
          j JSON,
          jb JSONB,
          m mood,
          arr_i INTEGER[],
          arr_t TEXT[]
        );
      `;
      await db.execute("CREATE TYPE mood AS ENUM ('happy', 'neutral', 'sad')");
      const createAllTypes = ddl.split(";")[1];
      if (!createAllTypes) throw new Error("missing DDL");
      await db.execute(createAllTypes);
      await pg.exec(ddl);

      const bigIntPos = 9_007_199_254_740_995n;
      const bigIntNeg = -9_007_199_254_740_997n;
      const bigDec = "12345678901234567890.123456";
      const uuidUpper = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";

      await db.insert("all_types", [
        {
          id: 1,
          i2: 32000,
          i8: bigIntPos,
          f4: 1.5,
          f8: 3.141592653589793,
          b: true,
          t: "hello 🌍",
          vc: "short",
          num: bigDec,
          num_free: "999999999999999999999999999999.50",
          d: "2024-02-29",
          tm: "13:45:30.123456",
          ts: "2024-02-29T13:45:30.123456Z",
          tstz: new Date("2024-02-29T13:45:30.500Z"),
          iv: "1 year 2 mons 3 days 04:05:06",
          u: uuidUpper,
          j: '{ "b": 1, "a": 2 }',
          jb: '{ "b": 1, "a": 2, "b": 3 }',
          m: "happy",
          arr_i: [1, null, 3],
          arr_t: ["alpha", null, "beta"],
        },
        {
          id: 2,
          i2: -32000,
          i8: bigIntNeg,
          f4: -2.25,
          f8: -0.5,
          b: false,
          t: "",
          vc: "1234567890",
          num: -12345678901234567890n,
          num_free: "NaN",
          d: "2000-01-01",
          tm: "24:00:00",
          ts: "1999-12-31 23:59:59",
          tstz: "2025-06-15 10:00:00+02:00",
          iv: "-2 days 01:30:00",
          u: "{550e8400-e29b-41d4-a716-446655440000}",
          j: "[1, 2, 3]",
          jb: "[1, 2, 3]",
          m: "sad",
          arr_i: [],
          arr_t: "{one,NULL,two}",
        },
        {
          id: 3,
          i2: null,
          i8: null,
          f4: null,
          f8: null,
          b: null,
          t: null,
          vc: null,
          num: null,
          num_free: null,
          d: null,
          tm: null,
          ts: null,
          tstz: null,
          iv: null,
          u: null,
          j: null,
          jb: null,
          m: null,
          arr_i: null,
          arr_t: null,
        },
      ]);

      await pg.query(
        `INSERT INTO all_types VALUES
          (1, 32000, 9007199254740995, 1.5, 3.141592653589793, true, 'hello 🌍', 'short',
           12345678901234567890.123456, 999999999999999999999999999999.50,
           '2024-02-29', '13:45:30.123456', '2024-02-29 13:45:30.123456', '2024-02-29T13:45:30.500Z',
           '1 year 2 mons 3 days 04:05:06', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
           '{ "b": 1, "a": 2 }', '{ "b": 1, "a": 2, "b": 3 }', 'happy',
           ARRAY[1, NULL, 3], ARRAY['alpha', NULL, 'beta']),
          (2, -32000, -9007199254740997, -2.25, -0.5, false, '', '1234567890',
           -12345678901234567890, 'NaN',
           '2000-01-01', '24:00:00', '1999-12-31 23:59:59', '2025-06-15 10:00:00+02:00',
           '-2 days 01:30:00', '550e8400-e29b-41d4-a716-446655440000',
           '[1, 2, 3]', '[1, 2, 3]', 'sad',
           ARRAY[]::int[], ARRAY['one', NULL, 'two']),
          (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
           NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
      );

      const nextRows = (
        await db.query(
          `SELECT id, i2, i8, f4, f8, b, t, vc, num, num_free, d, tm, u, j, jb, m, arr_i, arr_t
           FROM all_types ORDER BY id`,
        )
      ).rows();
      const pgRows = (
        await pg.query(
          `SELECT id, i2, i8, f4, f8, b, t, vc, num, num_free, d::text, tm::text, u::text, j::text, jb::text, m::text, arr_i, arr_t
           FROM all_types ORDER BY id`,
        )
      ).rows as Array<Record<string, unknown>>;

      expect(nextRows.length).toBe(3);
      for (let i = 0; i < 3; i++) {
        const n = nextRows[i];
        const p = pgRows[i];
        if (!n || !p) throw new Error("missing row");
        expect(n.id).toBe(p.id);
        expect(n.i2).toBe(p.i2);
        expect(normalizeForPg(n.i8)).toBe(normalizeForPg(p.i8));
        expect(n.f4).toBe(p.f4);
        expect(n.f8).toBe(p.f8);
        expect(n.b).toBe(p.b);
        expect(n.t).toBe(p.t);
        expect(n.vc).toBe(p.vc);
        expect(n.num).toBe(p.num);
        expect(n.num_free).toBe(p.num_free);
        expect(n.d).toBe(p.d);
        expect(n.tm).toBe(p.tm);
        expect(n.u).toBe(p.u);
        expect(n.j).toBe(p.j);
        expect(n.jb).toBe(p.jb);
        expect(n.m).toBe(p.m);
        expect(n.arr_i).toEqual(p.arr_i);
        expect(n.arr_t).toEqual(p.arr_t);
      }

      // Verify BYTEA round-trip via native catalog table (SQL front end refuses BYTEA DDL)
      await owner.core.write((s) =>
        s.changeCatalog({
          kind: "createTable",
          table: tableInput(
            "blobs",
            [column("id", INT, false), column("bin", { kind: "bytes" }, true)],
            {
              primaryKey: [0],
            },
          ),
        }),
      );
      const rawBytes = new Uint8Array([0, 1, 2, 254, 255]);
      await db.insert("blobs", [
        { id: 1, bin: rawBytes },
        { id: 2, bin: new Uint8Array(0) },
        { id: 3, bin: null },
      ]);
      const updatedBlob = await db.update("blobs", [{ id: 2, bin: new Uint8Array([9, 8, 7]) }], {
        returning: ["id", "bin"],
      });
      expect(updatedBlob.rows()).toEqual([{ id: 2, bin: new Uint8Array([9, 8, 7]) }]);
      expect((await db.query("SELECT id, bin FROM blobs ORDER BY id")).rows()).toEqual([
        { id: 1, bin: rawBytes },
        { id: 2, bin: new Uint8Array([9, 8, 7]) },
        { id: 3, bin: null },
      ]);

      // Verify timestamp / timestamptz / interval precision directly
      const temporal = (
        await db.query("SELECT id, ts, tstz, iv FROM all_types WHERE id <= 2 ORDER BY id")
      ).rows();
      expect(temporal[0]).toEqual({
        id: 1,
        ts: "2024-02-29T13:45:30.123456",
        tstz: "2024-02-29T13:45:30.500000Z",
        iv: "1 year 2 mons 3 days 04:05:06",
      });
      expect(temporal[1]).toEqual({
        id: 2,
        ts: "1999-12-31T23:59:59.000000",
        tstz: "2025-06-15T08:00:00.000000Z",
        iv: "-2 days +01:30:00",
      });

      // Columnar typed-array input with NULL validity bitmaps
      await db.execute(
        "CREATE TABLE col_in (id INTEGER PRIMARY KEY, big BIGINT, score DOUBLE PRECISION)",
      );
      await db.insert("col_in", {
        columns: {
          id: new Int32Array([10, 20, 30, 40]),
          big: {
            values: new BigInt64Array([100n, 999n, bigIntPos, 0n]),
            validity: makeValidityBytes([true, false, true, false]),
          },
          score: {
            values: new Float64Array([1.5, 2.5, 3.5, 4.5]),
            validity: makeValidityBytes([false, true, true, false]),
          },
        },
      });
      expect((await db.query("SELECT id, big, score FROM col_in ORDER BY id")).rows()).toEqual([
        { id: 10, big: 100n, score: null },
        { id: 20, big: null, score: 2.5 },
        { id: 30, big: bigIntPos, score: 3.5 },
        { id: 40, big: null, score: null },
      ]);

      // Direct WireInputColumn kinds `utf8` and `bool` with validity bitmaps via ComposedSession
      const session = owner.engine.openSession("test-client", 1, "direct-wire");
      await db.execute("CREATE TABLE wire_cols (id INTEGER PRIMARY KEY, flag BOOLEAN, label TEXT)");
      const encoded = new TextEncoder().encode("alphaomega");
      const run = session.write(
        {
          table: "wire_cols",
          op: "insert",
          names: ["id", "flag", "label"],
          columns: [
            { kind: "i32", values: new Int32Array([1, 2, 3]), validity: null },
            { kind: "bool", values: new Uint8Array([1, 0, 1]), validity: Uint32Array.of(0b101) },
            {
              kind: "utf8",
              bytes: encoded,
              offsets: new Int32Array([0, 5, 5, 10]),
              validity: Uint32Array.of(0b101),
            },
          ],
          rowCount: 3,
          ignoreConflicts: false,
          returning: null,
        },
        {
          signal: new AbortController().signal,
          request: null,
          windowBytes: 65536,
          frameRows: null,
        },
      );
      const outcome = await run.done;
      expect(outcome.rowCount).toBe(3);
      session.close();
      expect((await db.query("SELECT id, flag, label FROM wire_cols ORDER BY id")).rows()).toEqual([
        { id: 1, flag: true, label: "alpha" },
        { id: 2, flag: null, label: null },
        { id: 3, flag: true, label: "omega" },
      ]);

      // Validation refusals on bad type values (VARCHAR overflow, invalid enum, invalid jsonb, bad uuid)
      await expectSqlState(() => db.insert("all_types", [{ id: 10, vc: "12345678901" }]), "22001");
      await expectSqlState(() => db.insert("all_types", [{ id: 11, m: "angry" }]), "22P02");
      await expectSqlState(() => db.insert("all_types", [{ id: 12, jb: "{bad" }]), "22P02");
      await expectSqlState(() => db.insert("all_types", [{ id: 13, u: "not-a-uuid" }]), "22P02");
    } finally {
      await db.close();
      await owner.close();
      await pg.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("handles empty batches (rowCount === 0), default-only inserts, composite PKs, and malformed wire validation", async () => {
    const owner = await publicOwner({ planCacheBytes: 0 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute(
        `CREATE TABLE comp (
          k1 INTEGER NOT NULL,
          k2 TEXT NOT NULL,
          val INTEGER DEFAULT 42,
          PRIMARY KEY (k1, k2)
        )`,
      );

      // Empty batches across all four ops (with and without returning)
      for (const op of ["insert", "upsert", "update", "delete"] as const) {
        const res = await db[op]("comp", [], { returning: ["k1", "val"] });
        expect(res.affectedRows).toBe(0);
        expect(res.rowCount).toBe(0);
        expect(res.columns.map((c) => c.name)).toEqual(["k1", "val"]);
        expect(res.rows()).toEqual([]);
      }

      // Composite PK insert, upsert, update, delete
      await db.insert("comp", [
        { k1: 1, k2: "a", val: 10 },
        { k1: 1, k2: "b", val: 20 },
      ]);
      await db.upsert("comp", [
        { k1: 1, k2: "a", val: 11 },
        { k1: 2, k2: "a", val: 30 },
      ]);
      await db.update("comp", [{ k1: 1, k2: "b", val: 22 }]);
      const del = await db.delete("comp", [{ k1: 2, k2: "a" }], { returning: ["k1", "k2", "val"] });
      expect(del.rows()).toEqual([{ k1: 2, k2: "a", val: 30 }]);
      expect((await db.query("SELECT * FROM comp ORDER BY k1, k2")).rows()).toEqual([
        { k1: 1, k2: "a", val: 11 },
        { k1: 1, k2: "b", val: 22 },
      ]);

      // Default-only insert (`[{}]`, 0 supplied columns, rowCount = 1)
      await db.execute(
        "CREATE TABLE defs (id INTEGER PRIMARY KEY DEFAULT 7, tag TEXT DEFAULT 'auto')",
      );
      const defRes = await db.insert("defs", [{}], { returning: ["id", "tag"] });
      expect(defRes.rows()).toEqual([{ id: 7, tag: "auto" }]);

      // Generated column cannot be directly inserted or updated (428C9)
      await db.execute(
        "CREATE TABLE gen_t (id INTEGER PRIMARY KEY, x INTEGER NOT NULL, d INTEGER GENERATED ALWAYS AS (x * 2) STORED)",
      );
      await expectSqlState(() => db.insert("gen_t", [{ id: 1, x: 2, d: 4 }]), "428C9");
      await db.insert("gen_t", [{ id: 1, x: 2 }]);
      await expectSqlState(() => db.update("gen_t", [{ id: 1, d: 10 }]), "428C9");

      // Schema errors: missing table, missing column, missing PK on update/delete
      await expectSqlState(() => db.insert("no_such_table", [{ id: 1 }]), "42P01");
      await expectSqlState(() => db.insert("comp", [{ k1: 1, k2: "x", nope: 1 }]), "42703");
      await expectSqlState(() => db.update("comp", [{ k1: 1, val: 99 }]), "42P10");
      await expectSqlState(() => db.delete("comp", [{ k1: 1 }]), "42P10");

      // Columnar undefined cell -> typed 22023 error (no crash)
      await expectSqlState(
        () =>
          db.insert("comp", {
            columns: {
              k1: [5],
              k2: ["u"],
              val: [undefined as unknown as number],
            },
          }),
        "22023",
      );

      // Malformed wire payloads directly against ComposedSession.write -> typed errors, no crash
      const session = owner.engine.openSession("test-client", 1, "malformed");
      const baseCtx = {
        signal: new AbortController().signal,
        request: null,
        windowBytes: 65536,
        frameRows: null,
      };
      await expect(
        session.write(
          {
            table: "comp",
            op: "insert",
            names: ["k1", "k2"],
            columns: [{ kind: "i32", values: new Int32Array([1]), validity: null }],
            rowCount: 1,
            ignoreConflicts: false,
            returning: null,
          },
          baseCtx,
        ).done,
      ).rejects.toThrow(TypeError);
      await expect(
        session.write(
          {
            table: "comp",
            op: "insert",
            names: ["k1", "k1"],
            columns: [
              { kind: "i32", values: new Int32Array([1]), validity: null },
              { kind: "i32", values: new Int32Array([1]), validity: null },
            ],
            rowCount: 1,
            ignoreConflicts: false,
            returning: null,
          },
          baseCtx,
        ).done,
      ).rejects.toMatchObject({ sqlState: "42701" });
      session.close();
    } finally {
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("needs the same columns in every row, and refuses a repeated key where one row must win", async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT DEFAULT 'd')");
      await expect(
        db.insert("t", [
          { id: 1, a: 1 },
          { id: 2, b: "x" },
        ]),
      ).rejects.toMatchObject({
        sqlState: "08P01",
        message: expect.stringContaining("Batch rows must name the same columns") as string,
      });
      await db.insert("t", [
        { id: 1, a: 1 },
        { id: 2, a: 2 },
        { id: 3, a: 3 },
      ]);
      const twice = [
        { id: 1, a: 10 },
        { id: 1, a: 20 },
      ];
      await expectSqlState(() => db.insert("t", twice), "23505");
      await expectSqlState(() => db.upsert("t", twice), "21000");
      await expect(db.update("t", twice)).rejects.toThrow("Duplicate key in update");
      // Either row deletes the same one.
      expect((await db.delete("t", [{ id: 2 }, { id: 2 }, { id: 9 }])).affectedRows).toBe(1);
      expect((await db.query("SELECT id, a, b FROM t ORDER BY id")).tuples()).toEqual([
        [1, 1, "d"],
        [3, 3, "d"],
      ]);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("keeps columns named like members of Object.prototype", async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute(
        'CREATE TABLE t (id INT PRIMARY KEY, "__proto__" INT, "constructor" INT GENERATED ALWAYS AS ("__proto__" + 1) STORED)',
      );
      await db.execute('INSERT INTO t (id, "__proto__") VALUES (1, 5)');
      await db.insert("t", [
        Object.fromEntries([
          ["id", 2],
          ["__proto__", 7],
        ]),
      ]);
      await db.execute('UPDATE t SET "__proto__" = "__proto__" + 1');
      const rows = (await db.query("SELECT * FROM t ORDER BY id")).rows();
      expect(rows.map((row) => Object.entries(row))).toEqual(
        [
          [1, 6, 7],
          [2, 8, 9],
        ].map(([id, proto, next]) => [
          ["id", id],
          ["__proto__", proto],
          ["constructor", next],
        ]),
      );
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("supports transactions, savepoints, rollback, and refuses read-only transactions (25006)", async () => {
    const owner = await publicOwner({ planCacheBytes: 0 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE tx_t (id INTEGER PRIMARY KEY, v TEXT NOT NULL)");

      // Callback transaction commit
      await db.transaction(async (tx) => {
        await tx.insert("tx_t", [
          { id: 1, v: "a" },
          { id: 2, v: "b" },
        ]);
        const r = await tx.update("tx_t", [{ id: 1, v: "a2" }], { returning: ["id", "v"] });
        expect(r.rows()).toEqual([{ id: 1, v: "a2" }]);
        await tx.delete("tx_t", [{ id: 2 }]);
      });
      expect((await db.query("SELECT * FROM tx_t ORDER BY id")).rows()).toEqual([
        { id: 1, v: "a2" },
      ]);

      // Callback transaction rollback on error leaves prior state untouched
      await expect(
        db.transaction(async (tx) => {
          await tx.insert("tx_t", [{ id: 3, v: "rolled-back" }]);
          throw new Error("boom");
        }),
      ).rejects.toThrow("boom");
      expect((await db.query("SELECT * FROM tx_t ORDER BY id")).rows()).toEqual([
        { id: 1, v: "a2" },
      ]);

      // Explicit BEGIN / SAVEPOINT / ROLLBACK TO / COMMIT on Session 0
      await db.execute("BEGIN");
      await db.insert("tx_t", [{ id: 10, v: "keep" }]);
      await db.execute("SAVEPOINT sp1");
      await db.insert("tx_t", [{ id: 11, v: "discard" }]);
      await db.upsert("tx_t", [{ id: 10, v: "overwritten-then-undone" }]);
      await db.execute("ROLLBACK TO sp1");
      await db.insert("tx_t", [{ id: 12, v: "after-sp" }]);
      await db.execute("COMMIT");
      expect((await db.query("SELECT * FROM tx_t ORDER BY id")).rows()).toEqual([
        { id: 1, v: "a2" },
        { id: 10, v: "keep" },
        { id: 12, v: "after-sp" },
      ]);

      // Read-only transaction refuses all four batch ops with SQLSTATE 25006
      for (const op of ["insert", "upsert", "update", "delete"] as const) {
        await expectSqlState(
          () =>
            db.transaction(
              async (tx) => {
                await tx[op]("tx_t", [{ id: 99, ...(op === "delete" ? {} : { v: "ro" }) }]);
              },
              { readOnly: true },
            ),
          "25006",
        );
      }

      // Failed batch write inside explicit BEGIN puts session into failed state (25P02)
      await db.execute("BEGIN READ ONLY");
      await expectSqlState(() => db.insert("tx_t", [{ id: 50, v: "no" }]), "25006");
      await expectSqlState(() => db.query("SELECT 1"), "25P02");
      await db.execute("ROLLBACK");
    } finally {
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("enforces CHECK, NOT NULL, FK actions (CASCADE/SET NULL/RESTRICT), triggers, and FTS indexes", async () => {
    const owner = await publicOwner({ planCacheBytes: 0 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      // CHECK & NOT NULL
      await db.execute(
        "CREATE TABLE guarded (id INTEGER PRIMARY KEY, n INTEGER NOT NULL CHECK (n > 0))",
      );
      await expectSqlState(() => db.insert("guarded", [{ id: 1, n: -5 }]), "23514");
      await expectSqlState(() => db.insert("guarded", [{ id: 1, n: null }]), "23502");
      await db.insert("guarded", [{ id: 1, n: 5 }]);
      await expectSqlState(() => db.update("guarded", [{ id: 1, n: 0 }]), "23514");
      expect((await db.query("SELECT * FROM guarded")).rows()).toEqual([{ id: 1, n: 5 }]);

      // Foreign key CASCADE, SET NULL, RESTRICT
      await db.execute("CREATE TABLE parents (id INTEGER PRIMARY KEY, name TEXT)");
      await db.execute(
        "CREATE TABLE children_cascade (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parents(id) ON DELETE CASCADE)",
      );
      await db.execute(
        "CREATE TABLE children_setnull (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parents(id) ON DELETE SET NULL)",
      );
      await db.execute(
        "CREATE TABLE children_restrict (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parents(id) ON DELETE RESTRICT)",
      );
      await db.insert("parents", [
        { id: 1, name: "p1" },
        { id: 2, name: "p2" },
      ]);
      await db.insert("children_cascade", [{ id: 10, pid: 1 }]);
      await db.insert("children_setnull", [{ id: 20, pid: 1 }]);
      await db.insert("children_restrict", [{ id: 30, pid: 2 }]);

      // Deleting parent 2 fails with 23001 (RESTRICT; PostgreSQL 18 keeps 23503 for NO ACTION)
      await expectSqlState(() => db.delete("parents", [{ id: 2 }]), "23001");
      // Deleting parent 1 cascades to children_cascade and sets NULL in children_setnull
      await db.delete("parents", [{ id: 1 }]);
      expect((await db.query("SELECT * FROM children_cascade")).rowCount).toBe(0);
      expect((await db.query("SELECT * FROM children_setnull")).rows()).toEqual([
        { id: 20, pid: null },
      ]);

      // Native triggers fire on batch insert, update, delete
      await db.execute("CREATE TABLE src (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
      await db.execute("CREATE TABLE audit (k INTEGER, ev TEXT NOT NULL, val INTEGER)");
      await db.execute(
        `CREATE TRIGGER tr_ins AFTER INSERT ON src FOR EACH ROW
         BEGIN INSERT INTO audit VALUES (NEW.id * 10 + 1, 'ins', NEW.v); END`,
      );
      await db.execute(
        `CREATE TRIGGER tr_upd AFTER UPDATE ON src FOR EACH ROW
         BEGIN INSERT INTO audit VALUES (NEW.id * 10 + 2, 'upd', NEW.v); END`,
      );
      await db.execute(
        `CREATE TRIGGER tr_del AFTER DELETE ON src FOR EACH ROW
         BEGIN INSERT INTO audit VALUES (OLD.id * 10 + 3, 'del', OLD.v); END`,
      );
      await db.insert("src", [
        { id: 1, v: 100 },
        { id: 2, v: 200 },
      ]);
      await db.update("src", [{ id: 1, v: 150 }]);
      await db.delete("src", [{ id: 2 }]);
      expect((await db.query("SELECT k, ev, val FROM audit ORDER BY k")).rows()).toEqual([
        { k: 11, ev: "ins", val: 100 },
        { k: 12, ev: "upd", val: 150 },
        { k: 21, ev: "ins", val: 200 },
        { k: 23, ev: "del", val: 200 },
      ]);

      // FTS index stays in sync across insert, upsert, update, delete
      await db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");
      const docsTable = owner.core.harness.path.catalog.tableByName("docs");
      if (!docsTable) throw new Error("missing docs table");
      const bodyCol = docsTable.columns.find((c) => c.name === "body");
      if (!bodyCol) throw new Error("missing body col");
      const { id: _ftsId, ...ftsInput } = ftsDef(1, docsTable.id, bodyCol.id);
      void _ftsId;
      await owner.core.write((s) => s.changeCatalog({ kind: "createFts", fts: ftsInput }));
      await db.insert("docs", [
        { id: 1, body: "minnow database engine" },
        { id: 2, body: "postgresql wire protocol" },
      ]);
      expect(
        (
          await db.query("SELECT id FROM docs WHERE MATCH(body) AGAINST 'minnow' ORDER BY id")
        ).rows(),
      ).toEqual([{ id: 1 }]);
      await db.upsert("docs", [
        { id: 2, body: "minnow streaming batch" },
        { id: 3, body: "minnow triggers" },
      ]);
      expect(
        (
          await db.query("SELECT id FROM docs WHERE MATCH(body) AGAINST 'minnow' ORDER BY id")
        ).rows(),
      ).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }]);
      await db.update("docs", [{ id: 1, body: "something unrelated" }]);
      await db.delete("docs", [{ id: 3 }]);
      expect(
        (
          await db.query("SELECT id FROM docs WHERE MATCH(body) AGAINST 'minnow' ORDER BY id")
        ).rows(),
      ).toEqual([{ id: 2 }]);
    } finally {
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("streams multi-batch writes under memory cap, refuses 53200 cleanly, cancels with 57014, and allows concurrent reads", async () => {
    // 1. Multi-batch (> BATCH_ROWS) insert + concurrent reads on same client and second client
    const owner = await publicOwner({ planCacheBytes: 0, capBytes: 64 * 1024 * 1024 });
    const db1 = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const ch2 = new MessageChannel();
    const client2 = new ProtocolClient();
    owner.server.accept(ch2.port2);
    await client2.connect(ch2.port1);
    const db2 = new MinnowDatabaseClient(client2, { ready: Promise.resolve() });
    try {
      await db1.execute("CREATE TABLE bulk (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)");
      await db1.insert("bulk", [{ id: 0, payload: "seed" }]);

      // Measure baseline governor usage after setup & idle
      await owner.client.send({ t: "admin", op: "catalog", args: [] }).promise;
      const total = BATCH_ROWS * 2 + 37; // 4,133 rows (> 2 batches)
      const ids = new Int32Array(total);
      const payloads = new Array<string>(total);
      for (let i = 0; i < total; i++) {
        ids[i] = i + 1;
        payloads[i] = `row-${String(i + 1)}-data`;
      }

      // Fire a multi-batch insert and concurrent reads on BOTH clients while it runs
      const writePromise = db1.insert("bulk", { columns: { id: ids, payload: payloads } });
      const [sameClientRead, otherClientRead] = await Promise.all([
        db1.query("SELECT COUNT(*) AS n FROM bulk"),
        db2.query("SELECT COUNT(*) AS n FROM bulk"),
      ]);
      const writeResult = await writePromise;
      expect(writeResult.affectedRows).toBe(total);
      // Snapshot isolation: each concurrent read saw either pre-commit (1) or post-commit (total + 1)
      expect([1, total + 1]).toContain(Number(sameClientRead.rows()[0]?.n));
      expect([1, total + 1]).toContain(Number(otherClientRead.rows()[0]?.n));
      // RYOW immediately after write resolves
      expect((await db1.query("SELECT COUNT(*) AS n FROM bulk")).rows()).toEqual([
        { n: total + 1 },
      ]);

      // 2. Mid-flight cancel with dedicated fresh Governor -> exact 57014 & usedBytes === 0
      const cancelGov = new Governor(16 * 1024 * 1024);
      const exec = createExecutor();
      const lowered = owner.core.lowerer.lowerWrite(
        { table: "bulk", op: "insert", names: ["id", "payload"] },
        {
          catalog: owner.core.harness.path.catalog,
          statistics: { table: () => null },
          costs: EXECUTOR_COSTS,
        },
      );
      const prepared = exec.prepare(lowered.plan);
      const tx = await owner.core.harness.path.begin();
      const ac = new AbortController();
      const cancelRows = BATCH_ROWS * 4;
      const cancelIds = new Int32Array(cancelRows);
      const cancelTexts = new Array<string>(cancelRows);
      for (let i = 0; i < cancelRows; i++) {
        cancelIds[i] = 100_000 + i;
        cancelTexts[i] = "x".repeat(64);
      }
      try {
        const statement = tx.statement({ rules, signal: ac.signal });
        const execution = prepared.execute({
          parameters: [],
          input: {
            columns: [
              { kind: "i32", values: cancelIds, validity: null },
              { kind: "values", values: cancelTexts },
            ],
            rowCount: cancelRows,
          },
          statementTime: 0n,
          reads: directChunkReads,
          governor: cancelGov,
          spill: owner.core.spill,
          queryId: 9001,
          sequences: null,
          sequenceSession: null,
          signal: ac.signal,
          returning: "atExecuted",
          snapshot: null,
          statement,
        });
        queueMicrotask(() => ac.abort());
        await expectSqlState(() => execution.executed, "57014");
        await execution.settled?.().catch(() => undefined);
      } finally {
        tx.rollback();
      }
      expect(cancelGov.usedBytes).toBe(0);
      expect((await db1.query("SELECT COUNT(*) AS n FROM bulk WHERE id >= 100000")).rows()).toEqual(
        [{ n: 0 }],
      );

      // 3. Tight memory cap with dedicated fresh Governor -> exact 53200 & usedBytes === 0
      const tightGov = new Governor(2 * 1024 * 1024);
      const txTight = await owner.core.harness.path.begin();
      try {
        const statement = txTight.statement({ rules });
        const execution = prepared.execute({
          parameters: [],
          input: {
            columns: [
              { kind: "i32", values: new Int32Array([200_000]), validity: null },
              { kind: "values", values: ["a".repeat(3 * 1024 * 1024)] },
            ],
            rowCount: 1,
          },
          statementTime: 0n,
          reads: directChunkReads,
          governor: tightGov,
          spill: owner.core.spill,
          queryId: 9002,
          sequences: null,
          sequenceSession: null,
          returning: "atExecuted",
          snapshot: null,
          statement,
        });
        const err = await expectSqlState(() => execution.executed, "53200");
        expect(err).toBeInstanceOf(MemoryAdmissionError);
        await execution.settled?.().catch(() => undefined);
      } finally {
        txTight.rollback();
      }
      expect(tightGov.usedBytes).toBe(0);

      // 4. Tight memory cap end-to-end through MinnowDatabaseClient -> 53200 & 0 rows committed
      await db1.execute("CREATE TABLE big_rows (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");
      const oversized = "b".repeat(50 * 1024 * 1024);
      await expectSqlState(() => db1.insert("big_rows", [{ id: 1, body: oversized }]), "53200");
      expect((await db1.query("SELECT COUNT(*) AS n FROM big_rows")).rows()).toEqual([{ n: 0 }]);

      // 5. Verify zero leaked bytes on clean batch completion with fresh Governor
      const cleanGov = new Governor(16 * 1024 * 1024);
      const txClean = await owner.core.harness.path.begin();
      try {
        const cleanLowered = owner.core.lowerer.lowerWrite(
          { table: "bulk", op: "insert", names: ["id", "payload"] },
          {
            catalog: txClean.catalog,
            statistics: { table: () => null },
            costs: EXECUTOR_COSTS,
          },
        );
        const preparedClean = exec.prepare(cleanLowered.plan);
        const statement = txClean.statement({ rules });
        const execution = preparedClean.execute({
          parameters: [],
          input: {
            columns: [
              { kind: "i32", values: new Int32Array([300_000, 300_001]), validity: null },
              { kind: "values", values: ["hello", "world"] },
            ],
            rowCount: 2,
          },
          statementTime: 0n,
          reads: directChunkReads,
          governor: cleanGov,
          spill: owner.core.spill,
          queryId: 9003,
          sequences: null,
          sequenceSession: null,
          returning: "atExecuted",
          snapshot: null,
          statement,
        });
        const summary = await execution.executed;
        expect(summary.rowCount).toBe(2);
        await execution.delivered;
        await execution.settled?.();
        await txClean.commit(null);
      } catch (error) {
        txClean.rollback();
        throw error;
      }
      expect(cleanGov.usedBytes).toBe(0);

      // 6. Multi-batch streaming releases each batch's varlen charge before encoding the next:
      // 12 rows × 320 KiB = 3.84 MiB total payload succeeds under a 5 MiB cap only because
      // BatchInputSource frees each batch before building the next (leaking across batches hits 53200).
      const streamGov = new Governor(5_000_000);
      const txStream = await owner.core.harness.path.begin();
      try {
        const streamLowered = owner.core.lowerer.lowerWrite(
          { table: "bulk", op: "insert", names: ["id", "payload"] },
          {
            catalog: txStream.catalog,
            statistics: { table: () => null },
            costs: EXECUTOR_COSTS,
          },
        );
        const preparedStream = exec.prepare(streamLowered.plan);
        const statement = txStream.statement({ rules });
        const chunkPayload = "z".repeat(320 * 1024);
        const streamCount = 12;
        const streamIds = Int32Array.from({ length: streamCount }, (_, i) => 400_001 + i);
        const streamPayloads = Array.from({ length: streamCount }, () => chunkPayload);
        const execution = preparedStream.execute({
          parameters: [],
          input: {
            columns: [
              { kind: "i32", values: streamIds, validity: null },
              { kind: "values", values: streamPayloads },
            ],
            rowCount: streamCount,
          },
          statementTime: 0n,
          reads: directChunkReads,
          governor: streamGov,
          spill: owner.core.spill,
          queryId: 9004,
          sequences: null,
          sequenceSession: null,
          returning: "atExecuted",
          snapshot: null,
          statement,
        });
        const summary = await execution.executed;
        expect(summary.rowCount).toBe(streamCount);
        await execution.delivered;
        await execution.settled?.();
        await txStream.commit(null);
      } catch (error) {
        txStream.rollback();
        throw error;
      }
      expect(streamGov.usedBytes).toBe(0);

      // 7. Variable-width TEXT PK update/delete and duplicate keys in same batch
      await db1.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER NOT NULL)");
      await db1.insert("kv", [
        { k: "alpha", v: 1 },
        { k: "beta", v: 2 },
      ]);
      await expect(
        db1.update(
          "kv",
          [
            { k: "alpha", v: 10 },
            { k: "alpha", v: 20 },
          ],
          { returning: ["k", "v"] },
        ),
      ).rejects.toThrow("Duplicate key in update");
      expect((await db1.query("SELECT v FROM kv WHERE k = 'alpha'")).rows()).toEqual([{ v: 1 }]);
      const dupDel = await db1.delete("kv", [{ k: "beta" }, { k: "beta" }], { returning: ["k"] });
      expect(dupDel.affectedRows).toBe(1);
      expect(dupDel.rows()).toEqual([{ k: "beta" }]);
    } finally {
      await db2.close();
      client2.close();
      ch2.port1.close();
      ch2.port2.close();
      await db1.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });

  it("single-rounds REAL text inputs and hex floats matching PostgreSQL and replays t:write ledger entries", async () => {
    const owner = await publicOwner({ planCacheBytes: 0 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const pg = new PGlite();
    await pg.waitReady;
    try {
      const ddl = "CREATE TABLE floats (id INTEGER PRIMARY KEY, r REAL, d DOUBLE PRECISION)";
      await db.execute(ddl);
      await pg.exec(ddl);

      // Value just above a float32 midpoint: double-rounding via float64 rounds down to 1,
      // while PostgreSQL's single-rounded float4in rounds up to 1.0000001.
      const midpoint = "1.00000005960464477625798673798840354720596224069595336914062";
      await db.insert("floats", [
        { id: 1, r: midpoint, d: "0x1.8p2" },
        { id: 2, r: "0x1p3", d: "0x1p-2" },
      ]);
      await db.execute("INSERT INTO floats VALUES (3, $1, $2)", [midpoint, "0x1.8p2"]);
      await pg.query("INSERT INTO floats VALUES (1, $1, $2)", [midpoint, "0x1.8p2"]);
      await pg.query("INSERT INTO floats VALUES (2, $1, $2)", ["0x1p3", "0x1p-2"]);
      await pg.query("INSERT INTO floats VALUES (3, $1, $2)", [midpoint, "0x1.8p2"]);

      const nextRows = (
        await db.query("SELECT id, r::text AS r, d::text AS d FROM floats ORDER BY id")
      ).rows();
      const pgRows = (
        await pg.query("SELECT id, r::text AS r, d::text AS d FROM floats ORDER BY id")
      ).rows;
      expect(nextRows).toEqual(pgRows);
      expect(nextRows[0]).toEqual({ id: 1, r: "1.0000001", d: "6" });
      expect(nextRows[1]).toEqual({ id: 2, r: "8", d: "0.25" });
      expect(nextRows[2]).toEqual({ id: 3, r: "1.0000001", d: "6" });

      // Exactly-once t:"write" ledger replay: without returning preserves command/rowCount;
      // with returning rejects with CommittedWithoutResultError; each row is written once.
      await db.execute("CREATE TABLE replay_t (id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
      const peer = raw(owner.server, "b7".repeat(16));
      const writeNoRet = {
        ...peer.statement(1, ""),
        t: "write" as const,
        table: "replay_t",
        op: "insert" as const,
        names: ["id", "v"],
        columns: [
          { kind: "i32" as const, values: new Int32Array([1]), validity: null },
          { kind: "values" as const, values: ["once"] },
        ],
        rowCount: 1,
        ignoreConflicts: false,
        returning: null,
      };
      peer.deliver(writeNoRet);
      const first = await peer.reply(1);
      expect(first).toMatchObject({
        t: "done",
        summary: { command: "INSERT", rowCount: 1, replayed: false },
      });
      peer.replies.length = 0;
      peer.deliver({ ...writeNoRet, retry: true });
      const replayed = await peer.reply(1);
      expect(replayed).toMatchObject({
        t: "done",
        summary: { command: "INSERT", rowCount: 1, replayed: true },
      });

      const writeWithRet = {
        ...peer.statement(2, ""),
        t: "write" as const,
        table: "replay_t",
        op: "insert" as const,
        names: ["id", "v"],
        columns: [
          { kind: "i32" as const, values: new Int32Array([2]), validity: null },
          { kind: "values" as const, values: ["with-ret"] },
        ],
        rowCount: 1,
        ignoreConflicts: false,
        returning: ["id", "v"],
      };
      peer.deliver(writeWithRet);
      const firstRet = await peer.reply(2);
      expect(firstRet).toMatchObject({
        t: "done",
        summary: { command: "INSERT", rowCount: 1, replayed: false },
      });
      peer.replies.length = 0;
      peer.deliver({ ...writeWithRet, retry: true });
      const replayedRet = await peer.reply(2);
      expect(replayedRet).toMatchObject({
        t: "error",
        error: { name: "CommittedWithoutResultError" },
      });

      expect((await db.query("SELECT id, v FROM replay_t ORDER BY id")).rows()).toEqual([
        { id: 1, v: "once" },
        { id: 2, v: "with-ret" },
      ]);
    } finally {
      await pg.close();
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });
});
