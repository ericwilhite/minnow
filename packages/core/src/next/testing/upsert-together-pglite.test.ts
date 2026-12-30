/**
 * INSERT … ON CONFLICT DO UPDATE of many rows, whose updates are computed together
 * (exec/modify-upsert.ts), against PostgreSQL — both ordinary tables and tables with stored
 * generated columns.
 *
 * Law (PostgreSQL, INSERT, "ON CONFLICT Clause"): SET and WHERE see the existing row under the
 * table's name and the proposed one as `excluded`; stored generated columns are computed after
 * assignments and BEFORE triggers, before CHECK, NOT NULL, UNIQUE, and foreign-key checks; rows
 * that WHERE leaves alone are locked and not counted; a row is affected at most once (21000).
 * Rows are taken in the order proposed, so where several fail, the statement's error is the first
 * one's.
 *
 * Generated:
 * 1. Ordinary tables: 60 to 260 old rows in flushed groups, in memory or in both, some with NULLs
 *    and some deleted; 2 to 200 proposals in random order, from VALUES or a SELECT, some new, some
 *    repeated; SET lists over integers, NUMERIC, TEXT, dates and constants, with WHERE or without;
 *    CHECK, second UNIQUE index, foreign key or generated column; failing rows including mixed
 *    errors (22012, 23514, 23502, 23505, 21000).
 * 2. Generated-column tables: text, numeric and jsonb inputs; generated column indexed, UNIQUE,
 *    checked by CHECK, referenced in ON CONFLICT WHERE (both table and excluded), returned by
 *    RETURNING, partly conflicting batches, and BEFORE/AFTER triggers, plus work counters verifying
 *    that non-failing multi-row batches update together rather than one row at a time and that
 *    UPDATE / ON CONFLICT DO UPDATE open only the old columns needed from durable groups (indexed,
 *    unassigned, OLD-referenced, trigger-read, and enforced foreign-key columns).
 *
 * Limits: one PGlite session, no concurrent writers. UNIQUE is checked when the statement ends and
 * in PostgreSQL at each row, so a statement with a duplicate of the second key has no other error.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, UPSERT_TOGETHER_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { FlatVector } from "../vector/vector.js";
import { ColumnStore } from "../exec/column-store.js";
import { ChunkReader } from "../page/reader.js";
import { TableWriterImpl } from "../write/transaction.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const TABLES = 6;
const STATEMENTS = 8;

const reach = createReach("upsert together", UPSERT_TOGETHER_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
afterEach(() => {
  vi.restoreAllMocks();
});

const SETS = [
  "v = t.v + excluded.v",
  "v = excluded.v, pad = excluded.pad",
  "v = t.v + excluded.v, pad = excluded.pad || '/' || t.pad",
  "n = t.n * 1.5 + excluded.n, d = t.d",
  "n = excluded.n, pad = t.n::text || coalesce(excluded.pad, '-')",
  "d = greatest(t.d, excluded.d), g = coalesce(t.g, excluded.g, 0) + 1",
  "pad = CASE WHEN t.v > excluded.v THEN t.pad ELSE upper(excluded.pad) END",
  "g = NULL, v = t.id",
];
const WHERES = [
  "",
  " WHERE t.v % 2 = 0",
  " WHERE excluded.g > t.g",
  " WHERE t.pad <> excluded.pad",
];
const RULES = [
  "",
  ", CHECK (v <= 900)",
  ", UNIQUE (u)",
  ", UNIQUE (u), CHECK (v <= 900)",
  ", total NUMERIC GENERATED ALWAYS AS (n + v) STORED",
  ", FOREIGN KEY (g) REFERENCES parent (g)",
];
const MIXED = [
  "v = CASE excluded.v WHEN 999 THEN 5000 WHEN 998 THEN NULL ELSE t.v END",
  "v = CASE excluded.v WHEN 999 THEN NULL WHEN 998 THEN 5000 ELSE t.v END",
  "v = CASE excluded.v WHEN 999 THEN 1 / (excluded.v - 999) WHEN 998 THEN NULL ELSE t.v END",
];
/** SET lists that fail for the rows whose proposed `v` is 999, or in another way where it is 998. */
const DUPLICATE = "u = CASE WHEN excluded.v = 999 THEN 1 ELSE t.u END, pad = t.pad || excluded.pad";
const FAILING = [
  "v = 100 / (excluded.v - 999)",
  "v = CASE WHEN excluded.v = 999 THEN 5000 ELSE t.v END",
  "v = CASE WHEN excluded.v = 999 THEN NULL ELSE t.v + 1 END",
  ...MIXED,
  DUPLICATE,
];

it.each(seedsFor("next-upsert-together", [0xd201, 0xd202, 0xd203, 0xd204]))(
  "updates the rows PostgreSQL does, or ends with its error (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const int = (low: number, high: number) => low + Math.floor(random() * (high - low + 1));
    const pick = <T>(from: readonly T[]): T => from[int(0, from.length - 1)] as T;
    const maybe = (value: string, type: string) => (random() < 0.1 ? `NULL::${type}` : value);
    /** Rows of each read of old rows, in the statement that runs. */
    let reads: number[] = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { read } = TableWriterImpl.prototype;
    vi.spyOn(TableWriterImpl.prototype, "read").mockImplementation(function (
      this: TableWriterImpl,
      locators,
      columns,
    ) {
      reads.push(locators.length);
      return read.call(this, locators, columns);
    });

    for (let table = 0; table < TABLES; table++) {
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 32 << 20,
      });
      const both = async (sql: string) => {
        await db.execute(sql);
        await pg.exec(sql);
      };
      const row = (id: number, v: number, u: number) =>
        `(${[
          id,
          v,
          maybe(String(int(1, 9)), "INT"),
          u,
          maybe(`${String(int(-50, 50))}.${String(int(10, 99))}`, "NUMERIC"),
          maybe(`DATE '2024-01-01' + ${String(int(0, 700))}`, "DATE"),
          maybe(`'p${String(int(0, 99))}'`, "TEXT"),
        ].join(", ")})`;
      const columns = "(id, v, g, u, n, d, pad)";
      try {
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        await both("CREATE TABLE parent (g INT PRIMARY KEY)");
        await both("INSERT INTO parent SELECT i FROM generate_series(0, 40) s(i)");
        const rule = RULES[table % RULES.length] ?? "";
        const generated = rule.includes("GENERATED");
        await both(
          `CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, n NUMERIC(9, 2), d DATE, pad TEXT${rule})`,
        );
        const count = int(60, 260);
        const old = Array.from({ length: count }, (_, k) => row(k + 1, int(0, 400), k + 1));
        const place = pick(["flushed groups", "memory", "both"] as const);
        const cut = place === "both" ? count >>> 1 : count;
        await both(`INSERT INTO t ${columns} VALUES ${old.slice(0, cut).join(", ")}`);
        if (place !== "memory") await db.compact();
        if (cut < count) await both(`INSERT INTO t ${columns} VALUES ${old.slice(cut).join(", ")}`);
        await both(`DELETE FROM t WHERE id % 17 = 3`);

        for (let k = 0; k < STATEMENTS; k++) {
          reach.beginHistory();
          const size = pick([2, 5, 40, 200]);
          const fresh = pick([0, 0, 0.3]);
          const ids = new Set<number>();
          while (ids.size < Math.min(size, count))
            ids.add(random() < fresh ? int(1_000, 9_000) : int(1, count));
          const keys = [...ids];
          const failing = random() < 0.34;
          const second = rule.includes("UNIQUE") && k % 4 === 0;
          const set = failing ? (second ? DUPLICATE : pick(FAILING)) : pick(SETS);
          if (random() < 0.15 && set !== DUPLICATE) keys.push(pick(keys));
          const bad = new Map(
            failing ? [998, 999].map((mark) => [int(0, keys.length - 1), mark] as const) : [],
          );
          const base = 10_000 * (table * STATEMENTS + k + 1);
          const values = keys
            .map((id, at) => row(id, bad.get(at) ?? int(0, 400), base + at))
            .join(", ");
          const source =
            random() < 0.5
              ? `${columns} VALUES ${values}`
              : `${columns} SELECT * FROM (VALUES ${values}) s${columns}`;
          const sql = `INSERT INTO t ${source} ON CONFLICT (id) DO UPDATE SET ${set}${pick(WHERES)}`;
          reads = [];
          const actual = await db.execute(sql).then(
            ({ affectedRows }) => ({ affectedRows }),
            (error: unknown) => ({ error: (error as { sqlState?: string }).sqlState ?? error }),
          );
          const expected = await pg.query(sql).then(
            ({ affectedRows }) => ({ affectedRows }),
            (error: unknown) => ({ error: (error as { code?: string }).code }),
          );
          expect(actual, sql).toEqual(expected);
          if (reads.some((rows) => rows > 1)) reach.reach(`computed together, rows in ${place}`);
          if (reads.length > 1) reach.reach("cut into halves");
          if ("error" in expected)
            reach.reach(
              `ends with ${expected.error as "21000" | "22012" | "23502" | "23505" | "23514"}`,
            );
          if ("error" in expected && MIXED.includes(set) && bad.size === 2)
            reach.reach("two rows that fail in different ways");
          const all = `SELECT id, v, g, u, n::text, d::text, pad${generated ? ", total::text" : ""} FROM t ORDER BY id`;
          expect((await db.query(all)).tuples(), sql).toEqual(
            (await pg.query<unknown[]>(all, [], { rowMode: "array" })).rows,
          );
        }
      } finally {
        await db.close();
      }
    }
  },
);

interface GeneratedShape {
  readonly name: string;
  readonly ddl: string;
  readonly indexSql: string | null;
  readonly genCol: string;
  readonly inputKind: "text" | "numeric" | "jsonb";
  readonly indexed: boolean;
  readonly unique: boolean;
  readonly check: boolean;
  readonly triggers: "none" | "all" | "update-only";
  readonly sets: readonly string[];
  readonly wheres: readonly string[];
  readonly failSet: string | null;
}

const GENERATED_SHAPES: readonly GeneratedShape[] = [
  {
    name: "text-indexed-check",
    ddl: "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, a TEXT, b TEXT, n NUMERIC(9, 2), j JSONB, g TEXT GENERATED ALWAYS AS (CASE WHEN a IS NULL THEN coalesce(b, 'nil') ELSE a || '-' || coalesce(b, 'nil') END) STORED, CHECK (length(g) <= 24))",
    indexSql: "CREATE INDEX idx_t_g ON t (g)",
    genCol: "g",
    inputKind: "text",
    indexed: true,
    unique: false,
    check: true,
    triggers: "none",
    sets: [
      "a = excluded.a, v = t.v + excluded.v",
      "b = excluded.b",
      "a = excluded.a, b = excluded.b",
      "a = CASE WHEN t.v > excluded.v THEN NULL ELSE excluded.a END, v = excluded.v",
    ],
    wheres: ["", " WHERE t.g <> excluded.g", " WHERE excluded.g LIKE 'a%'", " WHERE t.v % 2 = 0"],
    failSet:
      "a = CASE excluded.v WHEN 999 THEN repeat('x', 30) ELSE excluded.a END, v = CASE excluded.v WHEN 998 THEN 10 / (excluded.v - 998) ELSE excluded.v END",
  },
  {
    name: "text-unique",
    ddl: "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, a TEXT, b TEXT, n NUMERIC(9, 2), j JSONB, g TEXT GENERATED ALWAYS AS (CASE WHEN a IS NULL THEN id::text || ':' || coalesce(b, 'nil') ELSE a || '-' || id::text END) STORED, UNIQUE (g))",
    indexSql: null,
    genCol: "g",
    inputKind: "text",
    indexed: true,
    unique: true,
    check: false,
    triggers: "none",
    sets: [
      "a = excluded.a, v = excluded.v",
      "b = excluded.b, a = NULL",
      "a = excluded.a, b = excluded.b",
    ],
    wheres: ["", " WHERE excluded.g <> t.g", " WHERE t.v % 2 = 0"],
    // UNIQUE (g) collision (23505) is verified explicitly on table `ug` below.
    failSet: null,
  },
  {
    name: "numeric-indexed-check",
    ddl: "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, a TEXT, b TEXT, n NUMERIC(9, 2), j JSONB, total NUMERIC GENERATED ALWAYS AS (n + v) STORED, CHECK (total <= 1200))",
    indexSql: "CREATE INDEX idx_t_total ON t (total)",
    genCol: "total",
    inputKind: "numeric",
    indexed: true,
    unique: false,
    check: true,
    triggers: "none",
    sets: ["v = t.v + excluded.v", "n = excluded.n", "v = excluded.v, n = t.n + excluded.n"],
    wheres: ["", " WHERE excluded.total > t.total", " WHERE t.total < 500"],
    failSet:
      "v = CASE excluded.v WHEN 999 THEN 2000 WHEN 998 THEN NULL ELSE excluded.v END, n = excluded.n",
  },
  {
    name: "jsonb-indexed-check",
    ddl: "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, a TEXT, b TEXT, n NUMERIC(9, 2), j JSONB, jtag TEXT GENERATED ALWAYS AS (coalesce(j->>'k', 'empty') || ':' || v::text) STORED, CHECK (length(jtag) <= 32))",
    indexSql: "CREATE INDEX idx_t_jtag ON t (jtag)",
    genCol: "jtag",
    inputKind: "jsonb",
    indexed: true,
    unique: false,
    check: true,
    triggers: "none",
    sets: ["j = excluded.j", "v = excluded.v", "j = excluded.j, v = t.v + excluded.v"],
    wheres: ["", " WHERE excluded.jtag <> t.jtag", " WHERE t.jtag LIKE 'k%'"],
    failSet:
      'j = CASE excluded.v WHEN 999 THEN \'{"k":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}\'::jsonb ELSE excluded.j END, v = CASE excluded.v WHEN 998 THEN 10 / (excluded.v - 998) ELSE excluded.v END',
  },
  {
    name: "text-triggers-check",
    ddl: "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, a TEXT, b TEXT, n NUMERIC(9, 2), j JSONB, g TEXT GENERATED ALWAYS AS (CASE WHEN a IS NULL THEN coalesce(b, 'nil') ELSE a || '-' || coalesce(b, 'nil') END) STORED, CHECK (length(g) <= 24))",
    indexSql: "CREATE INDEX idx_t_g ON t (g)",
    genCol: "g",
    inputKind: "text",
    indexed: true,
    unique: false,
    check: true,
    triggers: "all",
    sets: ["a = excluded.a, v = excluded.v", "b = excluded.b", "a = excluded.a, b = excluded.b"],
    wheres: ["", " WHERE excluded.g <> t.g"],
    failSet:
      "a = CASE excluded.v WHEN 999 THEN repeat('x', 30) ELSE excluded.a END, v = CASE excluded.v WHEN 998 THEN NULL ELSE excluded.v END",
  },
  {
    name: "text-update-only-triggers",
    ddl: "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, a TEXT, b TEXT, n NUMERIC(9, 2), j JSONB, g TEXT GENERATED ALWAYS AS (CASE WHEN a IS NULL THEN coalesce(b, 'nil') ELSE a || '-' || coalesce(b, 'nil') END) STORED)",
    indexSql: "CREATE INDEX idx_t_g ON t (g)",
    genCol: "g",
    inputKind: "text",
    indexed: true,
    unique: false,
    check: false,
    triggers: "update-only",
    sets: ["a = excluded.a, v = excluded.v", "b = excluded.b", "a = excluded.a, b = excluded.b"],
    wheres: ["", " WHERE excluded.g <> t.g"],
    failSet:
      "v = CASE excluded.v WHEN 999 THEN NULL WHEN 998 THEN 10 / (excluded.v - 998) ELSE excluded.v END, a = excluded.a",
  },
];

it.each(seedsFor("next-upsert-together-generated", [0xd211, 0xd212, 0xd213, 0xd214]))(
  "computes generated columns in batches and matches PostgreSQL (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const int = (low: number, high: number) => low + Math.floor(random() * (high - low + 1));
    const pick = <T>(from: readonly T[]): T => from[int(0, from.length - 1)] as T;
    const maybe = (value: string, type: string) => (random() < 0.15 ? `NULL::${type}` : value);

    let reads: number[] = [];
    let singleRowUpdates = 0;
    let batchedUpdateRows = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { read, update } = TableWriterImpl.prototype;
    vi.spyOn(TableWriterImpl.prototype, "read").mockImplementation(function (
      this: TableWriterImpl,
      locators,
      columns,
    ) {
      reads.push(locators.length);
      return read.call(this, locators, columns);
    });
    vi.spyOn(TableWriterImpl.prototype, "update").mockImplementation(function (
      this: TableWriterImpl,
      batch,
      written,
      prefetched,
    ) {
      const count = batch.selection?.count ?? batch.length;
      if (count === 1) singleRowUpdates += 1;
      else if (count > 1) batchedUpdateRows += count;
      return update.call(this, batch, written, prefetched);
    });

    for (const shape of GENERATED_SHAPES) {
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 32 << 20,
      });
      const both = async (sql: string) => {
        await db.execute(sql);
        await pg.exec(sql);
      };
      const row = (id: number, v: number) =>
        `(${[
          id,
          v,
          maybe(`'a${String(int(0, 19))}'`, "TEXT"),
          maybe(`'b${String(int(0, 19))}'`, "TEXT"),
          maybe(`${String(int(-20, 60))}.${String(int(10, 99))}`, "NUMERIC"),
          maybe(`'{"k":"k${String(int(0, 15))}"}'::jsonb`, "JSONB"),
        ].join(", ")})`;
      const columns = "(id, v, a, b, n, j)";
      try {
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        await both(shape.ddl);
        if (shape.indexSql !== null) await both(shape.indexSql);
        if (shape.triggers === "all") {
          await both("CREATE TABLE audit (tag TEXT, id INT, g TEXT)");
          await db.execute(
            `CREATE TRIGGER trg_bi BEFORE INSERT ON t FOR EACH ROW BEGIN
              INSERT INTO audit VALUES ('bi', NEW.id, NEW.a);
            END`,
          );
          await db.execute(
            `CREATE TRIGGER trg_ai AFTER INSERT ON t FOR EACH ROW BEGIN
              INSERT INTO audit VALUES ('ai', NEW.id, NEW.g);
            END`,
          );
          await db.execute(
            `CREATE TRIGGER trg_bu BEFORE UPDATE ON t FOR EACH ROW BEGIN
              INSERT INTO audit VALUES ('bu', OLD.id, OLD.g);
            END`,
          );
          await db.execute(
            `CREATE TRIGGER trg_au AFTER UPDATE ON t FOR EACH ROW BEGIN
              INSERT INTO audit VALUES ('au', NEW.id, NEW.g);
            END`,
          );
          await pg.exec(`
            CREATE FUNCTION f_bi() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit VALUES ('bi', NEW.id, NEW.a); RETURN NEW; END $$;
            CREATE FUNCTION f_ai() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit VALUES ('ai', NEW.id, NEW.g); RETURN NEW; END $$;
            CREATE FUNCTION f_bu() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit VALUES ('bu', OLD.id, OLD.g); RETURN NEW; END $$;
            CREATE FUNCTION f_au() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit VALUES ('au', NEW.id, NEW.g); RETURN NEW; END $$;
            CREATE TRIGGER trg_bi BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f_bi();
            CREATE TRIGGER trg_ai AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION f_ai();
            CREATE TRIGGER trg_bu BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f_bu();
            CREATE TRIGGER trg_au AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f_au();
          `);
        } else if (shape.triggers === "update-only") {
          // Separate audit targets per timing qualify for TriggerBatches, so BEFORE/AFTER UPDATE
          // triggers run in batches alongside the batched generated-column DO UPDATE path.
          await both(
            "CREATE TABLE audit_bu (aid SERIAL PRIMARY KEY, id INT, old_g TEXT, new_a TEXT)",
          );
          await both(
            "CREATE TABLE audit_au (aid SERIAL PRIMARY KEY, id INT, old_g TEXT, new_g TEXT)",
          );
          await db.execute(
            `CREATE TRIGGER trg_bu BEFORE UPDATE ON t FOR EACH ROW BEGIN
              INSERT INTO audit_bu (id, old_g, new_a) VALUES (OLD.id, OLD.g, NEW.a);
            END`,
          );
          await db.execute(
            `CREATE TRIGGER trg_au AFTER UPDATE ON t FOR EACH ROW BEGIN
              INSERT INTO audit_au (id, old_g, new_g) VALUES (OLD.id, OLD.g, NEW.g);
            END`,
          );
          await pg.exec(`
            CREATE FUNCTION f_bu() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_bu (id, old_g, new_a) VALUES (OLD.id, OLD.g, NEW.a); RETURN NEW; END $$;
            CREATE FUNCTION f_au() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_au (id, old_g, new_g) VALUES (OLD.id, OLD.g, NEW.g); RETURN NEW; END $$;
            CREATE TRIGGER trg_bu BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f_bu();
            CREATE TRIGGER trg_au AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f_au();
          `);
        }

        const count = int(40, 100);
        const seedRows = Array.from({ length: count }, (_, k) => row(k + 1, int(0, 200)));
        const place = pick(["flushed groups", "memory", "both"] as const);
        const cut = place === "both" ? count >>> 1 : count;
        await both(`INSERT INTO t ${columns} VALUES ${seedRows.slice(0, cut).join(", ")}`);
        if (place !== "memory") await db.compact();
        if (cut < count)
          await both(`INSERT INTO t ${columns} VALUES ${seedRows.slice(cut).join(", ")}`);

        // Statement 0: non-failing, no-RETURNING, partly conflicting batch with >= 2 existing
        // updates so the work counter asserts batched execution (including UPDATE-only triggers).
        for (let k = 0; k < 6; k++) {
          reach.beginHistory();
          const guaranteedBatch = k === 0 && shape.triggers !== "all";
          const returning = !guaranteedBatch && k === 1;
          const failing = !guaranteedBatch && !returning && k === 4;
          const repeatKey = !guaranteedBatch && !returning && !failing && k === 5;
          const size = guaranteedBatch ? 24 : pick([6, 16, 40]);
          const freshRate = guaranteedBatch ? 0.35 : pick([0, 0.4]);
          const existingIds: number[] = [];
          const freshIds: number[] = [];
          const used = new Set<number>();
          const baseFresh = 10_000 * (k + 1);
          while (used.size < Math.min(size, count)) {
            const wantFresh =
              (guaranteedBatch && freshIds.length < 4) ||
              (!guaranteedBatch && random() < freshRate);
            const id = wantFresh ? baseFresh + int(1, 5000) : int(1, count);
            if (used.has(id)) continue;
            used.add(id);
            if (id > count) freshIds.push(id);
            else existingIds.push(id);
          }
          // Statement 0 uses 2 contiguous turns (updates first, then inserts) so even UNIQUE(g)
          // tables update every existing row in one batch (and still exercise saving proposed
          // generated values across the preceding update). Later statements interleave.
          const keys: number[] = [];
          if (guaranteedBatch) {
            keys.push(...existingIds, ...freshIds);
          } else {
            const maxLen = Math.max(existingIds.length, freshIds.length);
            for (let i = 0; i < maxLen; i++) {
              const ex = existingIds[i];
              const fr = freshIds[i];
              if (k % 2 === 0) {
                if (ex !== undefined) keys.push(ex);
                if (fr !== undefined) keys.push(fr);
              } else {
                if (fr !== undefined) keys.push(fr);
                if (ex !== undefined) keys.push(ex);
              }
            }
          }
          const firstExisting = existingIds[0];
          if (repeatKey && firstExisting !== undefined) keys.push(firstExisting);

          const set = failing && shape.failSet !== null ? shape.failSet : pick(shape.sets);
          const where = guaranteedBatch
            ? ""
            : k === 2
              ? (shape.wheres[1] ?? "")
              : pick(shape.wheres);
          const bad = new Map<number, number>();
          if (failing && !shape.unique) {
            const idx1 = int(0, keys.length - 1);
            bad.set(idx1, 999);
            if (keys.length > 1) bad.set((idx1 + 1) % keys.length, 998);
          }

          const values = keys.map((id, at) => row(id, bad.get(at) ?? int(0, 200))).join(", ");
          const retClause = returning ? ` RETURNING id, v, ${shape.genCol}::text` : "";
          const sql = `INSERT INTO t ${columns} VALUES ${values} ON CONFLICT (id) DO UPDATE SET ${set}${where}${retClause}`;

          reads = [];
          singleRowUpdates = 0;
          batchedUpdateRows = 0;
          if (returning) {
            const actual = await db.execute(sql).then(
              (result) => ({ rows: result.tuples() }),
              (error: unknown) => ({ error: (error as { sqlState?: string }).sqlState ?? error }),
            );
            const expected = await pg.query<unknown[]>(sql, [], { rowMode: "array" }).then(
              (result) => ({ rows: result.rows }),
              (error: unknown) => ({ error: (error as { code?: string }).code }),
            );
            expect(actual, sql).toEqual(expected);
          } else {
            const actual = await db.execute(sql).then(
              ({ affectedRows }) => ({ affectedRows }),
              (error: unknown) => ({ error: (error as { sqlState?: string }).sqlState ?? error }),
            );
            const expected = await pg.query(sql).then(
              ({ affectedRows }) => ({ affectedRows }),
              (error: unknown) => ({ error: (error as { code?: string }).code }),
            );
            expect(actual, sql).toEqual(expected);
            if (guaranteedBatch && !("error" in expected)) {
              // Non-failing multi-row generated-column DO UPDATE must run in batches, not row by row.
              expect(singleRowUpdates, `row-by-row fallback on ${shape.name}: ${sql}`).toBe(0);
              expect(
                batchedUpdateRows,
                `no batched updates on ${shape.name}: ${sql}`,
              ).toBeGreaterThanOrEqual(2);
              expect(
                reads.some((r) => r > 1),
                `no batched read on ${shape.name}: ${sql}`,
              ).toBe(true);
            }
          }

          const ranBatched = reads.some((r) => r > 1) && batchedUpdateRows > 1;
          if (ranBatched) {
            reach.reach("computed together, generated column");
            if (shape.inputKind === "text") reach.reach("generated text input");
            if (shape.inputKind === "numeric") reach.reach("generated numeric input");
            if (shape.inputKind === "jsonb") reach.reach("generated jsonb input");
            if (shape.indexed) reach.reach("generated column indexed");
            if (shape.unique) reach.reach("generated column unique");
            if (shape.check) reach.reach("generated column CHECK");
            if (where.includes(shape.genCol)) reach.reach("generated column in ON CONFLICT WHERE");
            if (existingIds.length > 0 && freshIds.length > 0)
              reach.reach("generated column partly conflicting");
          }
          if (returning) reach.reach("generated column RETURNING");
          if (shape.triggers === "all") reach.reach("generated column triggers");
          if (shape.triggers === "update-only" && ranBatched)
            reach.reach("generated column batched UPDATE triggers");

          const all = `SELECT id, v, a, b, n::text, j::text, ${shape.genCol}::text FROM t ORDER BY id`;
          expect((await db.query(all)).tuples(), sql).toEqual(
            (await pg.query<unknown[]>(all, [], { rowMode: "array" })).rows,
          );
          if (shape.indexed) {
            const probeId = existingIds[0] ?? 1;
            const probeVal = (
              await pg.query<{ gv: string | null }>(
                `SELECT ${shape.genCol}::text AS gv FROM t WHERE id = $1`,
                [probeId],
              )
            ).rows[0]?.gv;
            if (probeVal !== null && probeVal !== undefined) {
              const idxQuery =
                shape.inputKind === "numeric"
                  ? `SELECT id, ${shape.genCol}::text FROM t WHERE ${shape.genCol} = ${probeVal} ORDER BY id`
                  : `SELECT id, ${shape.genCol}::text FROM t WHERE ${shape.genCol} = '${probeVal.replaceAll("'", "''")}' ORDER BY id`;
              expect((await db.query(idxQuery)).tuples(), idxQuery).toEqual(
                (await pg.query<unknown[]>(idxQuery, [], { rowMode: "array" })).rows,
              );
            }
          }
          if (shape.triggers === "all") {
            const auditSql = "SELECT tag, id, g FROM audit ORDER BY tag, id, g";
            expect((await db.query(auditSql)).tuples(), sql).toEqual(
              (await pg.query<unknown[]>(auditSql, [], { rowMode: "array" })).rows,
            );
          } else if (shape.triggers === "update-only") {
            for (const auditSql of [
              "SELECT id, old_g, new_a FROM audit_bu ORDER BY id, old_g, new_a",
              "SELECT id, old_g, new_g FROM audit_au ORDER BY id, old_g, new_g",
            ]) {
              expect((await db.query(auditSql)).tuples(), sql).toEqual(
                (await pg.query<unknown[]>(auditSql, [], { rowMode: "array" })).rows,
              );
            }
          }
        }
      } finally {
        await db.close();
      }
    }

    // Explicit UNIQUE violation (23505) on a generated column updated in batch, plus arbiter on
    // generated column (ON CONFLICT (g) DO NOTHING).
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 32 << 20,
    });
    try {
      await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
      const ddl =
        "CREATE TABLE ug (id INT PRIMARY KEY, a TEXT, b TEXT, g TEXT GENERATED ALWAYS AS (CASE WHEN a IS NULL THEN b ELSE a || '-' || b END) STORED, UNIQUE (g))";
      await db.execute(ddl);
      await pg.exec(ddl);
      const init = "INSERT INTO ug (id, a, b) VALUES (1, 'x', '1'), (2, 'y', '2'), (3, 'z', '3')";
      await db.execute(init);
      await pg.exec(init);

      // Batch DO UPDATE colliding on UNIQUE (g) raises 23505 and leaves table untouched.
      const dupSql =
        "INSERT INTO ug (id, a, b) VALUES (1, 'x', '1'), (2, 'x', '1') ON CONFLICT (id) DO UPDATE SET a = excluded.a, b = excluded.b";
      const actualDup = await db.execute(dupSql).then(
        ({ affectedRows }) => ({ affectedRows }),
        (error: unknown) => ({ error: (error as { sqlState?: string }).sqlState ?? error }),
      );
      const expectedDup = await pg.query(dupSql).then(
        ({ affectedRows }) => ({ affectedRows }),
        (error: unknown) => ({ error: (error as { code?: string }).code }),
      );
      expect(actualDup, dupSql).toEqual(expectedDup);
      expect(actualDup).toEqual({ error: "23505" });

      // ON CONFLICT on the generated UNIQUE key itself (DO NOTHING skips colliding generated key).
      const arbSql =
        "INSERT INTO ug (id, a, b) VALUES (10, 'x', '1'), (11, 'w', '4') ON CONFLICT (g) DO NOTHING";
      await db.execute(arbSql);
      await pg.exec(arbSql);
      const checkSql = "SELECT id, a, b, g FROM ug ORDER BY id";
      expect((await db.query(checkSql)).tuples()).toEqual(
        (await pg.query<unknown[]>(checkSql, [], { rowMode: "array" })).rows,
      );
    } finally {
      await db.close();
    }
  },
);

it("skips batch halving when an updated composite index keeps an unassigned dynamic column", async () => {
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 32 << 20,
  });
  try {
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    const ddl =
      "CREATE TABLE u_dyn (id INT PRIMARY KEY, tenant TEXT, a TEXT, slug TEXT GENERATED ALWAYS AS (coalesce(a, '') || '-' || id::text) STORED, UNIQUE (tenant, slug))";
    await db.execute(ddl);
    await pg.exec(ddl);
    const seed =
      "INSERT INTO u_dyn (id, tenant, a) SELECT x, 'ten-' || (x % 10)::text, 'v0-' || x::text FROM generate_series(1, 200) AS s(x)";
    await db.execute(seed);
    await pg.exec(seed);

    let batchReadRows = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { read } = TableWriterImpl.prototype;
    vi.spyOn(TableWriterImpl.prototype, "read").mockImplementation(function (
      this: TableWriterImpl,
      locators,
      columns,
    ) {
      batchReadRows += locators.length;
      return read.call(this, locators, columns);
    });

    const sql =
      "INSERT INTO u_dyn (id, tenant, a) SELECT x, 'ignored', 'v1-' || x::text FROM generate_series(1, 200) AS s(x) ON CONFLICT (id) DO UPDATE SET a = excluded.a";
    await db.execute(sql);
    await pg.exec(sql);

    // Unassigned dynamic `tenant` in UNIQUE (tenant, slug) is known in the constructor, so no
    // batched reads or halving retries should occur before falling back to row-by-row updates.
    expect(batchReadRows).toBe(0);
    const checkSql = "SELECT id, tenant, a, slug FROM u_dyn ORDER BY id";
    expect((await db.query(checkSql)).tuples()).toEqual(
      (await pg.query<unknown[]>(checkSql, [], { rowMode: "array" })).rows,
    );
  } finally {
    await db.close();
  }
});

it("evaluates ON CONFLICT WHERE in batch when an updated composite index keeps an unassigned dynamic column", async () => {
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 32 << 20,
  });
  try {
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    const ddl =
      "CREATE TABLE u_where (id INT PRIMARY KEY, tenant TEXT, a TEXT, v INT CHECK (v >= 0), slug TEXT GENERATED ALWAYS AS (coalesce(a, '') || '-' || id::text) STORED, UNIQUE (tenant, slug))";
    await db.execute(ddl);
    await pg.exec(ddl);
    const seed =
      "INSERT INTO u_where (id, tenant, a, v) SELECT x, 'ten-' || (x % 10)::text, 'v0-' || x::text, 100 FROM generate_series(1, 200) AS s(x)";
    await db.execute(seed);
    await pg.exec(seed);

    let batchReadRows = 0;
    let singleRowUpdates = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { read, update } = TableWriterImpl.prototype;
    vi.spyOn(TableWriterImpl.prototype, "read").mockImplementation(function (
      this: TableWriterImpl,
      locators,
      columns,
    ) {
      batchReadRows += locators.length;
      return read.call(this, locators, columns);
    });
    vi.spyOn(TableWriterImpl.prototype, "update").mockImplementation(function (
      this: TableWriterImpl,
      batch,
      transfer,
      prefetched,
    ) {
      const count = batch.selection?.count ?? batch.length;
      if (count === 1) singleRowUpdates += 1;
      return update.call(this, batch, transfer, prefetched);
    });

    // 1. WHERE skips every row: one batched read evaluates WHERE, zero row-by-row updates.
    const skipSql =
      "INSERT INTO u_where (id, tenant, a, v) SELECT x, 'ignored', 'v1-' || x::text, 50 FROM generate_series(1, 200) AS s(x) ON CONFLICT (id) DO UPDATE SET a = excluded.a, v = excluded.v WHERE u_where.v < excluded.v";
    const skipActual = await db.execute(skipSql);
    const skipExpected = await pg.query(skipSql);
    expect(skipActual.affectedRows).toBe(skipExpected.affectedRows);
    expect(skipActual.affectedRows).toBe(0);
    expect(batchReadRows).toBe(200);
    expect(singleRowUpdates).toBe(0);

    // 2. WHERE matches 12 of 200 rows: one batched read, only the 12 matching rows run row by row.
    batchReadRows = 0;
    singleRowUpdates = 0;
    const partialSql =
      "INSERT INTO u_where (id, tenant, a, v) SELECT x, 'ignored', 'v2-' || x::text, CASE WHEN x <= 12 THEN 200 ELSE 50 END FROM generate_series(1, 200) AS s(x) ON CONFLICT (id) DO UPDATE SET a = excluded.a, v = excluded.v WHERE u_where.v < excluded.v";
    const partialActual = await db.execute(partialSql);
    const partialExpected = await pg.query(partialSql);
    expect(partialActual.affectedRows).toBe(partialExpected.affectedRows);
    expect(partialActual.affectedRows).toBe(12);
    expect(batchReadRows).toBe(200);
    expect(singleRowUpdates).toBe(12);

    // 3. First-failing-row error precedence: row 1 matches WHERE and fails CHECK (23514),
    // while row 50 would throw division by zero (22012) in WHERE. Row 1's error must win.
    const errSql =
      "INSERT INTO u_where (id, tenant, a, v) VALUES (1, 'ig', 'bad', -1), (50, 'ig', 'zero', 0) ON CONFLICT (id) DO UPDATE SET a = excluded.a, v = excluded.v WHERE (CASE WHEN excluded.id = 50 THEN 1 / excluded.v ELSE 1 END) > 0";
    const errActual = await db.execute(errSql).then(
      ({ affectedRows }) => ({ affectedRows }),
      (error: unknown) => ({ error: (error as { sqlState?: string }).sqlState ?? error }),
    );
    const errExpected = await pg.query(errSql).then(
      ({ affectedRows }) => ({ affectedRows }),
      (error: unknown) => ({ error: (error as { code?: string }).code }),
    );
    expect(errActual).toEqual(errExpected);
    expect(errActual).toEqual({ error: "23514" });

    const checkSql = "SELECT id, tenant, a, v, slug FROM u_where ORDER BY id";
    expect((await db.query(checkSql)).tuples()).toEqual(
      (await pg.query<unknown[]>(checkSql, [], { rowMode: "array" })).rows,
    );
  } finally {
    await db.close();
  }
});

it("retains proposed generated values in a live store across update retirements (borrow fence)", async () => {
  // BoundTableRules.retireGenerated() closes each generated column's ColumnStore and frees its
  // pool charge. Poisoning closed ColumnStore backing buffers verifies that UpsertWriter never
  // reads proposed generated vectors after scope.retire() closes the preparation store — neither
  // during later inserts (!insertsFirst) nor during later EXCLUDED.<gen> reads (!twoWrites).
  const issued = new WeakMap<ColumnStore, readonly FlatVector[]>();
  const poison = (store: ColumnStore): void => {
    const vecs = issued.get(store);
    if (vecs === undefined) return;
    for (const vec of vecs) {
      if (vec.data.layout === "varlen") vec.data.bytes.fill(0x5a);
      else if (vec.data.layout === "i32") vec.data.values.fill(-1);
    }
    issued.delete(store);
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const { vectors, close, reset } = ColumnStore.prototype;
  vi.spyOn(ColumnStore.prototype, "vectors").mockImplementation(function (this: ColumnStore) {
    const out = vectors.call(this);
    issued.set(this, out);
    return out;
  });
  vi.spyOn(ColumnStore.prototype, "close").mockImplementation(function (this: ColumnStore) {
    poison(this);
    return close.call(this);
  });
  vi.spyOn(ColumnStore.prototype, "reset").mockImplementation(function (
    this: ColumnStore,
    release?: boolean,
  ) {
    if (release) poison(this);
    return reset.call(this, release);
  });

  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 32 << 20,
  });
  try {
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    const ddl =
      "CREATE TABLE fence (id INT PRIMARY KEY, u INT UNIQUE, a TEXT, b TEXT, g TEXT GENERATED ALWAYS AS (coalesce(a, '') || '-' || coalesce(b, '')) STORED)";
    await db.execute(ddl);
    await pg.exec(ddl);
    const seed =
      "INSERT INTO fence (id, u, a, b) SELECT x, x, 'a' || x::text, 'b' || x::text FROM generate_series(1, 40) AS s(x)";
    await db.execute(seed);
    await pg.exec(seed);

    // Case 1: updates precede inserts (!insertsFirst); the later insert reads proposed `g`.
    const rows1: string[] = [];
    for (let id = 1; id <= 10; id++)
      rows1.push(`(${String(id)}, ${String(id)}, 'u1_${String(id)}', 'b${String(id)}')`);
    for (let id = 101; id <= 110; id++)
      rows1.push(`(${String(id)}, ${String(id)}, 'n1_${String(id)}', 'nb${String(id)}')`);
    const sql1 = `INSERT INTO fence (id, u, a, b) VALUES ${rows1.join(", ")} ON CONFLICT (id) DO UPDATE SET a = excluded.a`;
    await db.execute(sql1);
    await pg.exec(sql1);

    // Case 2: three turns (update -> insert -> update) on a table with a second UNIQUE index
    // (!twoWrites), reading EXCLUDED.g in both SET and WHERE across turns.
    const rows2: string[] = [];
    for (let id = 11; id <= 20; id++)
      rows2.push(`(${String(id)}, ${String(id)}, 'u2_${String(id)}', 'x${String(id)}')`);
    for (let id = 201; id <= 205; id++)
      rows2.push(`(${String(id)}, ${String(id)}, 'n2_${String(id)}', 'y${String(id)}')`);
    for (let id = 21; id <= 30; id++)
      rows2.push(`(${String(id)}, ${String(id)}, 'u3_${String(id)}', 'z${String(id)}')`);
    const sql2 = `INSERT INTO fence (id, u, a, b) VALUES ${rows2.join(", ")} ON CONFLICT (id) DO UPDATE SET b = excluded.g WHERE excluded.g <> fence.g`;
    await db.execute(sql2);
    await pg.exec(sql2);

    const checkSql = "SELECT id, u, a, b, g FROM fence ORDER BY id";
    expect((await db.query(checkSql)).tuples()).toEqual(
      (await pg.query<unknown[]>(checkSql, [], { rowMode: "array" })).rows,
    );
  } finally {
    await db.close();
  }
});

it("reads only needed old columns from durable groups during UPDATE and ON CONFLICT DO UPDATE", async () => {
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: 32 << 20,
  });
  try {
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    const extraCols = Array.from({ length: 17 }, (_, i) => `c${String(i + 1)} TEXT`);
    const ddl = `CREATE TABLE wide_sel (id INT PRIMARY KEY, k TEXT, g TEXT GENERATED ALWAYS AS (coalesce(k, '') || '-' || id::text) STORED, ${extraCols.join(", ")})`;
    await db.execute(ddl);
    await db.execute("CREATE INDEX idx_wide_sel_g ON wide_sel (g)");
    await pg.exec(ddl);
    await pg.exec("CREATE INDEX idx_wide_sel_g ON wide_sel (g)");

    const makeRows = (prefix: string) =>
      Array.from({ length: 120 }, (_, i) => {
        const row: Record<string, string | number> = {
          id: i + 1,
          k: `${prefix}_k_${String(i + 1)}`,
        };
        for (let c = 1; c <= 17; c++)
          row[`c${String(c)}`] = `${prefix}_c${String(c)}_${String(i + 1)}`;
        return row;
      });
    await db.insert("wide_sel", makeRows("init"));
    const pgInitCols = ["id", "k", ...Array.from({ length: 17 }, (_, i) => `c${String(i + 1)}`)];
    const pgInitVals = makeRows("init")
      .map(
        (r) =>
          `(${String(r.id)}, '${String(r.k)}', ${Array.from({ length: 17 }, (_, i) => `'${String(r[`c${String(i + 1)}`])}'`).join(", ")})`,
      )
      .join(", ");
    await pg.exec(`INSERT INTO wide_sel (${pgInitCols.join(", ")}) VALUES ${pgInitVals}`);
    await db.compact();

    const openedColIds = new Set<number>();
    const origOpen = ChunkReader.open.bind(ChunkReader);
    vi.spyOn(ChunkReader, "open").mockImplementation((space, stored, options) => {
      openedColIds.add(stored.columnId);
      return origOpen(space, stored, options);
    });
    const observedReadSlots: Array<{ defined: number; unread: number }> = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { read: origRead } = TableWriterImpl.prototype;
    vi.spyOn(TableWriterImpl.prototype, "read").mockImplementation(function (
      this: TableWriterImpl,
      locators,
      columns,
    ) {
      const out = origRead.call(this, locators, columns);
      const record = <T extends readonly unknown[]>(vecs: T): T => {
        let defined = 0;
        let unread = 0;
        for (const v of vecs) {
          if (v === undefined) unread++;
          else defined++;
        }
        observedReadSlots.push({ defined, unread });
        return vecs;
      };
      return out instanceof Promise ? out.then(record) : record(out);
    });

    // 1. Full-row upsert on durable rows: only indexed old columns (id, g) should be opened,
    // and the 18 unread column slots must be structurally undefined (not missing-value constants).
    openedColIds.clear();
    observedReadSlots.length = 0;
    const upd1 = makeRows("u1").slice(0, 40);
    await db.upsert("wide_sel", upd1);
    const pgUpd1Vals = upd1
      .map(
        (r) =>
          `(${String(r.id)}, '${String(r.k)}', ${Array.from({ length: 17 }, (_, i) => `'${String(r[`c${String(i + 1)}`])}'`).join(", ")})`,
      )
      .join(", ");
    const pgSetAll = ["k", ...Array.from({ length: 17 }, (_, i) => `c${String(i + 1)}`)]
      .map((name) => `${name} = excluded.${name}`)
      .join(", ");
    await pg.exec(
      `INSERT INTO wide_sel (${pgInitCols.join(", ")}) VALUES ${pgUpd1Vals} ON CONFLICT (id) DO UPDATE SET ${pgSetAll}`,
    );
    expect(openedColIds.size).toBe(2);
    expect(observedReadSlots.length).toBeGreaterThan(0);
    expect(observedReadSlots.every((s) => s.defined === 2 && s.unread === 18)).toBe(true);

    // 2. Partial DO UPDATE reading OLD.c3 and assigning c1, c2: skips assigned unindexed c1, c2.
    await db.compact();
    openedColIds.clear();
    const partialSql =
      "INSERT INTO wide_sel (id, c1, c2) SELECT x, 'p1_' || x::text, 'p2_' || x::text FROM generate_series(1, 30) AS s(x) ON CONFLICT (id) DO UPDATE SET c1 = excluded.c1, c2 = wide_sel.c3 || '/' || excluded.c2";
    await db.execute(partialSql);
    await pg.exec(partialSql);
    // 20 total columns minus 2 assigned non-indexed columns (c1, c2) = 18 columns opened.
    expect(openedColIds.size).toBe(18);

    // 3. AFTER UPDATE trigger reading OLD.c5 during full-row upsert: opens id, g, and c5 (3 columns).
    await db.compact();
    const auditDdl = "CREATE TABLE wide_sel_audit (id INT, old_c5 TEXT, new_g TEXT)";
    const trigDdl =
      "CREATE TRIGGER wide_sel_au AFTER UPDATE ON wide_sel FOR EACH ROW BEGIN INSERT INTO wide_sel_audit (id, old_c5, new_g) VALUES (OLD.id, OLD.c5, NEW.g); END";
    await db.execute(auditDdl);
    await db.execute(trigDdl);
    await pg.exec(auditDdl);
    await pg.exec(
      "CREATE FUNCTION wide_sel_au_fn() RETURNS trigger AS $$ BEGIN INSERT INTO wide_sel_audit (id, old_c5, new_g) VALUES (OLD.id, OLD.c5, NEW.g); RETURN NEW; END; $$ LANGUAGE plpgsql; CREATE TRIGGER wide_sel_au AFTER UPDATE ON wide_sel FOR EACH ROW EXECUTE FUNCTION wide_sel_au_fn();",
    );
    openedColIds.clear();
    const updTrig = makeRows("u2").slice(80, 100);
    await db.upsert("wide_sel", updTrig);
    const pgUpdTrigVals = updTrig
      .map(
        (r) =>
          `(${String(r.id)}, '${String(r.k)}', ${Array.from({ length: 17 }, (_, i) => `'${String(r[`c${String(i + 1)}`])}'`).join(", ")})`,
      )
      .join(", ");
    await pg.exec(
      `INSERT INTO wide_sel (${pgInitCols.join(", ")}) VALUES ${pgUpdTrigVals} ON CONFLICT (id) DO UPDATE SET ${pgSetAll}`,
    );
    expect(openedColIds.size).toBe(3);

    const checkAll = `SELECT ${pgInitCols.join(", ")}, g FROM wide_sel ORDER BY id`;
    expect((await db.query(checkAll)).tuples()).toEqual(
      (await pg.query<unknown[]>(checkAll, [], { rowMode: "array" })).rows,
    );
    const checkAudit = "SELECT id, old_c5, new_g FROM wide_sel_audit ORDER BY id";
    expect((await db.query(checkAudit)).tuples()).toEqual(
      (await pg.query<unknown[]>(checkAudit, [], { rowMode: "array" })).rows,
    );
    const checkIdx = "SELECT id, g FROM wide_sel WHERE g = 'u2_k_85-85' ORDER BY id";
    expect((await db.query(checkIdx)).tuples()).toEqual(
      (await pg.query<unknown[]>(checkIdx, [], { rowMode: "array" })).rows,
    );

    // 4. Direct UPDATE on a plain table with an enforced FK and a NOT ENFORCED FK:
    // the enforced FK column is read (so insertRows compares real old vs new FK keys), while
    // NOT ENFORCED FK and assigned unindexed columns are skipped.
    await db.execute("CREATE TABLE wide_parent (id INT PRIMARY KEY)");
    await pg.exec("CREATE TABLE wide_parent (id INT PRIMARY KEY)");
    await db.execute("INSERT INTO wide_parent VALUES (1), (2)");
    await pg.exec("INSERT INTO wide_parent VALUES (1), (2)");
    const fkChildCols = Array.from({ length: 12 }, (_, i) => `v${String(i + 1)} TEXT`).join(", ");
    await db.execute(
      `CREATE TABLE wide_fk_child (id INT PRIMARY KEY, enf_p INT REFERENCES wide_parent(id), lax_p INT REFERENCES wide_parent(id) NOT ENFORCED, ${fkChildCols})`,
    );
    await pg.exec(
      `CREATE TABLE wide_fk_child (id INT PRIMARY KEY, enf_p INT REFERENCES wide_parent(id), lax_p INT, ${fkChildCols})`,
    );
    const childSeedVals = Array.from(
      { length: 20 },
      (_, i) =>
        `(${String(i + 1)}, 1, 777, ${Array.from({ length: 12 }, (_, c) => `'s${String(c + 1)}_${String(i + 1)}'`).join(", ")})`,
    ).join(", ");
    await db.execute(`INSERT INTO wide_fk_child VALUES ${childSeedVals}`);
    await pg.exec(`INSERT INTO wide_fk_child VALUES ${childSeedVals}`);
    await db.compact();

    // Updating all columns to valid parent 2 opens only id + enf_p (2 cols), skipping lax_p and v1..v12.
    openedColIds.clear();
    const fkValidSet = [
      "lax_p = 888",
      "enf_p = 2",
      ...Array.from({ length: 12 }, (_, i) => `v${String(i + 1)} = 'n${String(i + 1)}'`),
    ].join(", ");
    await db.execute(`UPDATE wide_fk_child SET ${fkValidSet} WHERE id <= 10`);
    await pg.exec(`UPDATE wide_fk_child SET ${fkValidSet} WHERE id <= 10`);
    expect(openedColIds.size).toBe(2);

    // Updating enf_p to deleted parent 999 must still fail with 23503 (never treated as unchanged).
    const fkBadSet = [
      "lax_p = 888",
      "enf_p = 999",
      ...Array.from({ length: 12 }, (_, i) => `v${String(i + 1)} = 'b${String(i + 1)}'`),
    ].join(", ");
    const badActual = await db.execute(`UPDATE wide_fk_child SET ${fkBadSet} WHERE id = 11`).then(
      () => "ok",
      (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
    );
    const badExpected = await pg.query(`UPDATE wide_fk_child SET ${fkBadSet} WHERE id = 11`).then(
      () => "ok",
      (error: unknown) => (error as { code?: string }).code ?? String(error),
    );
    expect(badActual).toBe(badExpected);
    expect(badActual).toBe("23503");

    const checkFk = "SELECT id, lax_p, enf_p, v1, v12 FROM wide_fk_child ORDER BY id";
    expect((await db.query(checkFk)).tuples()).toEqual(
      (await pg.query<unknown[]>(checkFk, [], { rowMode: "array" })).rows,
    );
  } finally {
    await db.close();
  }
});

it("keeps unread old columns structurally undefined across live queries, rekeys, FTS, triggers, RETURNING, CHECK/generated, FK actions, and WAL reopen", async () => {
  const backend = new MemoryBackend();
  const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 32 << 20 });
  const waitForRows = async <T extends object>(
    store: ReturnType<typeof db.liveQuery<T>>,
    pred: (rows: readonly T[]) => boolean,
  ): Promise<readonly T[]> => {
    const cur = store.getSnapshot();
    if (cur.status === "ready" && pred(cur.rows)) return cur.rows;
    return await new Promise<readonly T[]>((resolve, reject) => {
      const timer = setTimeout(() => {
        unsub();
        reject(new Error(`liveQuery timed out; last=${JSON.stringify(store.getSnapshot())}`));
      }, 10_000);
      const unsub = store.subscribe(() => {
        const snap = store.getSnapshot();
        if (snap.status === "error") {
          clearTimeout(timer);
          unsub();
          reject(snap.error instanceof Error ? snap.error : new Error(String(snap.error)));
        } else if (snap.status === "ready" && pred(snap.rows)) {
          clearTimeout(timer);
          unsub();
          resolve(snap.rows);
        }
      });
    });
  };
  try {
    // Primary key is column 2 (not column 0), so old[0] (pad1) is structurally undefined during
    // full-row upserts and updates — proving captureRekey, deleteRows, triggers, and FK follow
    // never touch old[0] or any other unread column.
    await db.execute(
      "CREATE TABLE down_t (pad1 TEXT, pad2 TEXT, id INT PRIMARY KEY, body TEXT, score INT CHECK (score >= 0), g TEXT GENERATED ALWAYS AS (coalesce(pad1, '') || ':' || id::text) STORED)",
    );
    await db.execute("CREATE INDEX idx_down_g ON down_t (g)");
    await db.execute(
      "CREATE TABLE down_child (cid INT PRIMARY KEY, pid INT REFERENCES down_t (id))",
    );
    await db.execute("CREATE TABLE down_audit (id INT, old_pad2 TEXT, new_g TEXT)");
    await db.execute(
      "CREATE TRIGGER down_au AFTER UPDATE ON down_t FOR EACH ROW BEGIN INSERT INTO down_audit (id, old_pad2, new_g) VALUES (OLD.id, OLD.pad2, NEW.g); END",
    );
    await db.execute(
      "INSERT INTO down_t (pad1, pad2, id, body, score) VALUES ('p1_a', 'p2_a', 1, 'alpha quartz', 10), ('p1_b', 'p2_b', 2, 'beta granite', 20)",
    );
    await db.execute("INSERT INTO down_child (cid, pid) VALUES (101, 1), (102, 2)");
    await db.compact();

    const live = db.liveQuery<{ id: number; pad1: string; body: string; g: string }>(
      "SELECT id, pad1, body, g FROM down_t ORDER BY id",
    );
    try {
      const initRows = await waitForRows(live, (rows) => rows.length === 2);
      expect(initRows).toEqual([
        { id: 1, pad1: "p1_a", body: "alpha quartz", g: "p1_a:1" },
        { id: 2, pad1: "p1_b", body: "beta granite", g: "p1_b:2" },
      ]);

      // 1. Full-row upsert (pad1 is unread -> old[0] === undefined; id, g, pad2 are read).
      await db.upsert("down_t", [
        { id: 1, pad1: "p1_a2", pad2: "p2_a2", body: "gamma obsidian", score: 15 },
      ]);
      const afterUpsert = await waitForRows(
        live,
        (rows) => rows.find((r) => r.id === 1)?.pad1 === "p1_a2",
      );
      expect(afterUpsert).toEqual([
        { id: 1, pad1: "p1_a2", body: "gamma obsidian", g: "p1_a2:1" },
        { id: 2, pad1: "p1_b", body: "beta granite", g: "p1_b:2" },
      ]);

      // 2. FTS search sees the updated body and no longer matches the replaced token.
      expect(
        (await db.query("SELECT id FROM down_t WHERE MATCH(body) AGAINST 'obsidian'")).tuples(),
      ).toEqual([[1]]);
      expect(
        (await db.query("SELECT id FROM down_t WHERE MATCH(body) AGAINST 'quartz'")).tuples(),
      ).toEqual([]);

      // 3. Rekeying non-column-0 PK + FK child follow + RETURNING + live query patch.
      const ret = await db.execute(
        "UPDATE down_t SET id = 11, pad1 = 'p1_r', pad2 = 'p2_r', body = 'delta basalt', score = 30 WHERE id = 1 RETURNING id, pad1, g",
      );
      expect(ret.tuples()).toEqual([[11, "p1_r", "p1_r:11"]]);
      const afterRekey = await waitForRows(
        live,
        (rows) => rows.some((r) => r.id === 11) && !rows.some((r) => r.id === 1),
      );
      expect(afterRekey).toEqual([
        { id: 2, pad1: "p1_b", body: "beta granite", g: "p1_b:2" },
        { id: 11, pad1: "p1_r", body: "delta basalt", g: "p1_r:11" },
      ]);
      expect((await db.query("SELECT cid, pid FROM down_child ORDER BY cid")).tuples()).toEqual([
        [101, 11],
        [102, 2],
      ]);

      // 4. CHECK violation still rejects an invalid full-row upsert cleanly without corrupting state.
      await expect(
        db.upsert("down_t", [{ id: 2, pad1: "bad", pad2: "bad", body: "bad", score: -5 }]),
      ).rejects.toThrow();

      // 5. AFTER UPDATE trigger captured real OLD.pad2 and NEW.g for both updates.
      expect(
        (
          await db.query("SELECT id, old_pad2, new_g FROM down_audit ORDER BY id, old_pad2")
        ).tuples(),
      ).toEqual([
        [1, "p2_a", "p1_a2:1"],
        [1, "p2_a2", "p1_r:11"],
      ]);
    } finally {
      await live.close();
    }
  } finally {
    await db.close();
  }

  // 6. WAL replay + statistics after closing and reopening on the same backend.
  const reopened = await MinnowDatabase.open({ backend, memoryLimitBytes: 32 << 20 });
  try {
    expect(
      (
        await reopened.query("SELECT id, pad1, pad2, body, score, g FROM down_t ORDER BY id")
      ).tuples(),
    ).toEqual([
      [2, "p1_b", "p2_b", "beta granite", 20, "p1_b:2"],
      [11, "p1_r", "p2_r", "delta basalt", 30, "p1_r:11"],
    ]);
    expect((await reopened.query("SELECT cid, pid FROM down_child ORDER BY cid")).tuples()).toEqual(
      [
        [101, 11],
        [102, 2],
      ],
    );
    expect(
      (await reopened.query("SELECT id FROM down_t WHERE MATCH(body) AGAINST 'basalt'")).tuples(),
    ).toEqual([[11]]);
    // Range query exercises segment/group statistics (min/max) on score after reopen.
    expect(
      (await reopened.query("SELECT id FROM down_t WHERE score >= 25 ORDER BY id")).tuples(),
    ).toEqual([[11]]);
  } finally {
    await reopened.close();
  }
});
