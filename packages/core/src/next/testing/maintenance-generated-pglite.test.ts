/**
 * Generated histories of storage maintenance, against PostgreSQL (PGlite).
 *
 * Law: maintenance changes no row (docs, storage, "Automatic maintenance & compacting storage"), so
 * after every step each table holds PostgreSQL's rows: by full scan, by key, by filters that can
 * skip row groups, by index, in aggregates, through a live query, in snapshots and cursors opened
 * before the maintenance, and after a reopen or a power loss. `checkIntegrity()` finds nothing, and
 * an idle database settles (access/write-path.ts, "Idle maintenance"). Full-text search and BYTEA
 * columns, which PGlite or SQL cannot express alike, are held to a map of what was written.
 *
 * Generated: the store; its row-group, merge, log and memory bounds; tables of every stored type,
 * with NULLs and values at the types' limits; writes, transactions that fail or roll back, foreign
 * keys with actions, triggers, columns, indexes and tables added and dropped; and between them
 * compaction (some of it aborted), automatic maintenance, log recycling, reindexing, reopens,
 * export and import, and power loss at storage steps.
 *
 * Limits: one owner; the OPFS files and IndexedDB are simulated; when automatic maintenance runs
 * depends on the clock, so a replayed seed repeats the statements but not every interleaving. After
 * a power loss the tables of random columns and the integrity check are compared, not the search,
 * BYTEA and foreign-key tables.
 */
import { PGlite } from "@electric-sql/pglite";
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { column, schema, table } from "../../engine/schema.js";
import { MAINTENANCE_GENERATED_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ftsDef } from "../access/fts-def.js";
import { MinnowDatabase } from "../owner/database.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { FastSimDisk, type PreCrashSnapshot } from "../storage/fast-sim-disk.test-support.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { SimLocks } from "../storage/sim-disk.js";
import { IDLE_FLUSH_MS } from "../write/log.js";
import { Harness } from "../write/test-support.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.stubGlobal("IDBKeyRange", IDBKeyRange);
vi.setConfig({ testTimeout: heavyTestTimeout(600_000) });

const SEEDS = seedsFor("next-maintenance-generated", [2, 18, 52, 65, 111, 143, 164]);
const STEPS = 24;
const reach = createReach("next-maintenance-generated", MAINTENANCE_GENERATED_REACH);

interface Kind {
  readonly type: string;
  readonly value: string;
  readonly special?: readonly string[];
  /** 0: no comparison; 1: = and IS NULL only; 2: also order; 3: also min/max */
  readonly order: 0 | 1 | 2 | 3;
  readonly sum?: true;
  readonly index?: false;
  /** Defaults for ADD COLUMN: one a catalog may hold as a literal, then a computed one. */
  readonly fill: readonly string[];
}
const TYPES: readonly Kind[] = [
  { type: "BOOLEAN", value: "n % 2 = 0", order: 2, fill: ["true", "1 < 2"] },
  {
    type: "SMALLINT",
    value: "(n % 30000)::smallint",
    special: ["(-32768)::smallint"],
    order: 3,
    sum: true,
    fill: ["7", "3 + 4"],
  },
  {
    type: "INTEGER",
    value: "n * 3",
    special: ["-2147483648", "2147483647"],
    order: 3,
    sum: true,
    fill: ["-5", "length('abcd')"],
  },
  { type: "INTEGER", value: "n % 5", order: 3, sum: true, fill: ["3", "2147483647 - 1"] },
  {
    type: "BIGINT",
    value: "n::bigint * 4000000000",
    special: ["9223372036854775807", "-9223372036854775807"],
    order: 3,
    sum: true,
    fill: ["9007199254740993", "-9223372036854775808"],
  },
  {
    type: "REAL",
    value: "(n::real / 4)::real",
    special: ["'NaN'::real", "'-Infinity'::real"],
    order: 3,
    fill: ["1.5", "'NaN'"],
  },
  {
    type: "DOUBLE PRECISION",
    value: "n::double precision / 3",
    special: ["'NaN'::float8", "'Infinity'::float8", "1e-300::float8", "1e308::float8"],
    order: 3,
    fill: ["2.25", "sqrt(2)"],
  },
  {
    type: "NUMERIC",
    value: "n::numeric / 8",
    special: [
      "'NaN'::numeric",
      "'Infinity'::numeric",
      "123456789012345678901234567890.5::numeric",
      "0.000000000000001::numeric",
    ],
    order: 3,
    sum: true,
    fill: ["'NaN'", "1.50 * 3"],
  },
  {
    type: "NUMERIC(12,3)",
    value: "(n::numeric / 8)::numeric(12,3)",
    special: ["(-999999999.999)::numeric(12,3)", "'NaN'::numeric(12,3)"],
    order: 3,
    sum: true,
    fill: ["1.250", "10 / 3.0"],
  },
  {
    type: "NUMERIC(30,2)",
    value: "n::numeric * 1000000000000000000000",
    special: ["1::numeric"],
    order: 3,
    sum: true,
    fill: ["9999999999999999999999.25"],
  },
  {
    type: "NUMERIC(38,0)",
    value: "(n % 9)::numeric(38,0)",
    special: ["99999999999999999999999999999999999999::numeric(38,0)"],
    order: 3,
    sum: true,
    fill: ["-99999999999999999999999999999999999999"],
  },
  {
    type: "TEXT",
    value: "'t' || md5(n::text)",
    special: ["''", "repeat('é', 40)"],
    order: 3,
    fill: ["'filled'", "upper('x') || repeat('é', 30)"],
  },
  {
    type: "TEXT",
    value: "'low' || (n % 4)::text",
    special: ["repeat('w', 3000)"],
    order: 3,
    fill: [`'${"long default ".repeat(30)}'`, "repeat('w', 3000)"],
  },
  {
    type: "TEXT",
    value: "repeat(chr(65 + n % 26), n % 700)",
    special: ["repeat('Z', 70000)", "repeat('Q', 65537)"],
    order: 3,
    index: false,
    fill: ["repeat('Z', 70000)"],
  },
  { type: "VARCHAR", value: "'v' || n::text", order: 3, fill: ["''", "5"] },
  {
    type: "VARCHAR(40)",
    value: "md5(n::text)",
    special: ["''"],
    order: 3,
    fill: ["'forty'", "md5('x')"],
  },
  {
    type: "VARCHAR(3)",
    value: "'é' || (n % 100)::text",
    order: 3,
    fill: ["'é1'", "left('abcdef', 3)"],
  },
  {
    type: "DATE",
    value: "DATE '2020-01-01' + n % 3000",
    special: ["DATE '0001-01-01'", "DATE '9999-12-31'"],
    order: 3,
    fill: ["'2021-02-03'", "DATE '2020-01-31' + 1"],
  },
  {
    type: "TIME",
    value: "TIME '00:00:01' + (n % 80000) * INTERVAL '1 second'",
    special: ["TIME '23:59:59.999999'"],
    order: 3,
    fill: ["'12:34:56'", "TIME '23:00:00' + INTERVAL '30 minutes'"],
  },
  {
    type: "TIMESTAMP",
    value: "TIMESTAMP '2020-01-01 00:00:00.5' + n * INTERVAL '1 minute'",
    special: ["TIMESTAMP '1900-01-01 00:00:00.000001'"],
    order: 3,
    fill: ["'2020-01-01 01:02:03'", "TIMESTAMP '2020-01-31 00:00:00' + INTERVAL '1 month'"],
  },
  {
    type: "TIMESTAMPTZ",
    value: "TIMESTAMPTZ '2020-01-01 00:00:00.25+00' + n * INTERVAL '1 minute'",
    order: 3,
    fill: ["'2020-01-01 00:00:00+02'", "TIMESTAMPTZ '2020-01-31 12:00:00+00' + INTERVAL '1 day'"],
  },
  {
    type: "INTERVAL",
    value: "n * INTERVAL '1 hour'",
    special: ["INTERVAL '-3 months 2 days'"],
    order: 2,
    index: false,
    fill: ["'1 day'", "INTERVAL '1 month' * 2"],
  },
  {
    type: "UUID",
    value: "md5(n::text)::uuid",
    order: 2,
    fill: ["'00000000-0000-0000-0000-0000000000ff'", "md5('x')::uuid"],
  },
  {
    type: "JSON",
    value: `('{"a": ' || n::text || '}')::json`,
    special: ["'null'::json", "'[1,  2]'::json"],
    order: 0,
    index: false,
    fill: ["'[1,  2]'"],
  },
  {
    type: "JSONB",
    value: `('{"a": ' || n::text || '}')::jsonb`,
    special: ["'null'::jsonb", "'\"s\"'::jsonb"],
    order: 0,
    index: false,
    fill: ["'{\"b\": 1}'", "'{\"b\": 1}'::jsonb || '{\"a\": 2}'::jsonb"],
  },
  {
    type: "gen_mood",
    value: "(CASE n % 3 WHEN 0 THEN 'sad' WHEN 1 THEN 'ok' ELSE 'happy' END)::gen_mood",
    order: 3,
    fill: ["'ok'", "'happy'::gen_mood"],
  },
  {
    type: "INTEGER[]",
    value: "ARRAY[n, NULL, n + 1]",
    special: ["'{}'::integer[]"],
    order: 0,
    index: false,
    fill: ["'{4,5}'", "ARRAY[1, NULL, 3]"],
  },
  {
    type: "TEXT[]",
    value: "ARRAY[n::text, NULL]",
    special: ["ARRAY['', 'a,b', '\"']"],
    order: 0,
    index: false,
    fill: ["ARRAY['', 'a,b', NULL]"],
  },
  {
    type: "NUMERIC[]",
    value: "ARRAY[n::numeric / 2]",
    order: 0,
    index: false,
    fill: ["ARRAY[1.50, NULL]"],
  },
];
/** Their defaults are past int64, which a stored default holds in another form. */
const LARGE_DEFAULTS = TYPES.filter(({ type }) => type.startsWith("NUMERIC(3"));
/** Finite numbers whose sum is out of range: AVG must refuse them, as PostgreSQL does. */
const OVERFLOWING: Kind = {
  type: "DOUBLE PRECISION",
  value: "(CASE n % 2 WHEN 0 THEN 1e308 ELSE 2.5 END)::float8",
  order: 3,
  fill: ["1e308"],
};
/** A different wide value in each row: the groups of a GROUP BY need room. */
const DISTINCT_WIDE: Kind = {
  type: "TEXT",
  value: "repeat(md5(n::text), 12)",
  order: 3,
  fill: ["'wide'"],
};

interface Column {
  readonly name: string;
  readonly kind: Kind;
  notNull: boolean;
  /** SQL for the row numbered n. */
  readonly value: string;
}
interface Table {
  readonly name: string;
  readonly key: readonly string[];
  columns: Column[];
  indexes: string[];
}

type Rows = Array<Record<string, unknown>>;
type Dump = Map<string, Rows>;
type Reader = Pick<MinnowDatabaseClient, "query">;

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  await pg.exec("SET TIME ZONE 'UTC'");
}, heavyTestTimeout(60_000));
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

const STORES = ["memory", "sim", "opfs", "indexeddb"] as const;
type Tuning = NonNullable<ConstructorParameters<typeof Harness>[4]>;

const lit = (text: string) => `'${text.replaceAll("'", "''")}'`;
const need = <T>(value: T | undefined): T => {
  if (value === undefined) throw new Error("missing");
  return value;
};
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
/** The one way a statement may fail that PostgreSQL does not: it cannot fit in memory. */
const refusedForMemory = (error: unknown) =>
  (error as { sqlState?: string } | null)?.sqlState === "53200";

for (const seed of SEEDS)
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (below: number) => Math.floor(random() * below),
      chance = (p: number) => random() < p,
      pick = <T>(list: readonly T[]): T => list[int(list.length)] as T;
    const store = pick(STORES);
    reach.reach(`store ${store}`);
    const small = pick([16, 48, 200, 1_024, undefined]);
    const big = chance(0.08);
    const tight = !big && chance(0.25);
    const memtableRows = big ? undefined : small;
    const capBytes = tight ? pick([24, 28, 40]) << 20 : 128 << 20;
    const idleGarbageBytes = chance(0.5) ? 1_024 : 16 << 20;
    const tuning: Tuning = {
      ...(chance(0.5) ? { logRecycleBytes: pick([4_096, 32_768]) } : {}),
      idleGarbageBytes,
      merges: {
        mode: chance(0.75) ? "auto" : "manual",
        ...(chance(0.4) ? { fanIn: 2 } : {}),
        ...(chance(0.3) && !big ? { splitEntries: pick([3, 20]) } : {}),
      },
      compaction: {
        ...(chance(0.6) ? { minSparseGroupRows: 8 } : {}),
        ...(chance(0.6) ? { minSmallGroupRun: 2 } : {}),
        ...(chance(0.4) && !big ? { targetGroupRows: pick([10, 100, 700]) } : {}),
        ...(chance(0.3) ? { maxGroupBytes: 1 } : {}),
        ...(chance(0.3) ? { gzip: false } : {}),
      },
    };
    /**
     * A refusal is right only under a tight cap, or for a merge of the thousands of tiny pieces
     * that `splitEntries` makes of one large run (by default a piece holds megabytes).
     */
    const excusedRefusal = (error: unknown) =>
      refusedForMemory(error) && (tight || tuning.merges?.splitEntries !== undefined);
    const refusedCompaction = (error: unknown) => {
      if (!excusedRefusal(error)) throw error;
    };
    const trace: string[] = [`-- ${JSON.stringify({ store, memtableRows, capBytes, tuning })}`];
    const at = () => `seed ${String(seed)}\n${trace.join(";\n")}`;

    const disk = new FastSimDisk({
      onStep: (step, live) => watch?.(step, live),
    });
    let watch: ((step: number, live: FastSimDisk) => void) | null = null;
    const factory = new IDBFactory();
    const harnessOver = (over: FastSimDisk): Harness => {
      const harness = new Harness(
        "strict",
        store === "sim" ? "sim" : "memory",
        memtableRows,
        over,
        tuning,
      );
      if (store === "opfs")
        Object.assign(harness, {
          backend: createOpfsBackend({
            directory: {
              getFileHandle: async (name) => ({
                createSyncAccessHandle: async () => over.open(name, true),
              }),
            },
            name: "db",
            locks: new SimLocks(),
          }),
        });
      if (store === "indexeddb")
        Object.assign(harness, {
          backend: createIndexedDbBackend({
            name: "db",
            locks: new SimLocks(),
            database: () => openIndexedDb(factory, "db"),
          }),
        });
      return harness;
    };
    const openCore = async (core: StorageCore) => {
      const owner = await publicOwner({
        core,
        capBytes,
        transactionIdleTimeoutMs: 3_600_000,
        abandonedStreamMs: 3_600_000,
      });
      return {
        owner,
        db: new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() }),
      };
    };
    let { owner, db } = await openCore(new StorageCore(undefined, undefined, harnessOver(disk)));

    const tables: Table[] = [];
    let next = 1;

    // ── Reading everything ────────────────────────────────────────────────────────────────
    const selectAll = (t: Table) =>
      `SELECT ${[...t.key, ...t.columns.map((c) => c.name)]
        .map((name) => `${name}::text AS ${name}`)
        .join(", ")} FROM ${t.name}`;
    const sorted = (rows: Rows) => rows.map((row) => JSON.stringify(row)).sort();
    const pgDump = async (): Promise<Dump> => {
      const out: Dump = new Map();
      for (const t of tables) out.set(t.name, (await pg.query<Rows[0]>(selectAll(t))).rows);
      return out;
    };
    let expected: Dump = new Map();
    const statements = () => tables.map((t) => [t.name, selectAll(t)] as const);
    const same = async (
      reader: Reader,
      want: Dump,
      reads = statements(),
      how = "",
    ): Promise<void> => {
      for (const [name, sql] of reads) {
        const actual = sorted((await reader.query<Rows[0]>(sql)).rows());
        const wanted = sorted(want.get(name) ?? []);
        if (actual.length === wanted.length && actual.every((row, k) => row === wanted[k]))
          continue;
        const missing = wanted.filter((row) => !actual.includes(row)).slice(0, 2);
        const extra = actual.filter((row) => !wanted.includes(row)).slice(0, 2);
        expect.fail(
          `${how} ${name}: ${String(actual.length)} rows, not ${String(wanted.length)}\nmissing ${missing.join("\n").slice(0, 2500)}\nextra ${extra.join("\n").slice(0, 2500)}\n${at()}`,
        );
      }
    };
    /** One query both engines answer. */
    const agree = async (reader: Reader, sql: string, params: unknown[] = []) => {
      let actual: Rows;
      try {
        actual = (await reader.query<Rows[0]>(sql, params as never)).rows();
      } catch (error) {
        throw new Error(`${sql}: ${String(error)}\n${at()}`, { cause: error });
      }
      const wanted = (await pg.query<Rows[0]>(sql, params)).rows;
      const norm = (rows: Rows) =>
        rows
          .map((row) =>
            JSON.stringify(row, (_, v: unknown) => (typeof v === "bigint" ? String(v) : v)),
          )
          .sort();
      expect(norm(actual), `${sql}\n${at()}`).toEqual(norm(wanted));
    };
    /** What PostgreSQL answers now: its rows, or that it refuses. */
    interface Answer {
      readonly sql: string;
      readonly rows: Rows | null;
    }
    const ask = async (sql: string): Promise<Answer> => {
      try {
        return { sql, rows: (await pg.query<Rows[0]>(sql)).rows };
      } catch {
        return { sql, rows: null };
      }
    };
    /** Sums of floats depend on the order of the rows: they agree to nine digits. */
    const close = (a: unknown, b: unknown): boolean =>
      a === b ||
      (typeof a === "number" &&
        typeof b === "number" &&
        (Object.is(a, b) || Math.abs(a - b) <= 1e-9 * Math.max(Math.abs(a), Math.abs(b))));
    const answered = async (reader: Reader, { sql, rows: wanted }: Answer, how: string) => {
      let actual: Rows | null = null,
        failure: unknown = null;
      try {
        actual = (await reader.query<Rows[0]>(sql)).rows();
      } catch (error) {
        if (refusedForMemory(error)) throw error;
        failure = error;
      }
      if (actual === null || wanted === null) {
        if (actual !== null || wanted !== null)
          expect.fail(
            `${how} ${sql}: ${actual === null ? `refused (${String(failure)})` : JSON.stringify(actual).slice(0, 300)}, PostgreSQL ${wanted === null ? "refuses" : JSON.stringify(wanted).slice(0, 300)}\n${at()}`,
          );
        return;
      }
      if (sql.includes(" AS avg ")) {
        if (!close(actual[0]?.avg, wanted[0]?.avg))
          expect.fail(
            `${how} ${sql}: ${String(actual[0]?.avg)} not ${String(wanted[0]?.avg)}\n${at()}`,
          );
        return;
      }
      expect(sorted(actual), `${how} ${sql}\n${at()}`).toEqual(sorted(wanted));
    };
    /** Aggregates, filters and ordered reads of one table, with PostgreSQL's answers now. */
    const questions = async (t: Table): Promise<Answer[]> => {
      const out: Answer[] = [];
      const some = [...t.columns].sort(() => random() - 0.5).slice(0, 4);
      const rows = expected.get(t.name) ?? [];
      for (const c of some) {
        const { order, sum, type } = c.kind;
        out.push(
          await ask(`SELECT count(*)::text AS a, count(${c.name})::text AS b FROM ${t.name}`),
          await ask(`SELECT count(*)::text AS a FROM ${t.name} WHERE ${c.name} IS NULL`),
          await ask(`SELECT count(*)::text AS a FROM ${t.name} WHERE ${c.name} IS NOT NULL`),
        );
        if (sum) out.push(await ask(`SELECT sum(${c.name})::text AS s FROM ${t.name}`));
        if (order === 0) continue;
        out.push(
          await ask(
            `SELECT ${c.name}::text AS v, count(*)::text AS n FROM ${t.name} GROUP BY ${c.name}`,
          ),
        );
        // Asked without casts, for the plan that keeps each group's values.
        if (type === "TEXT")
          out.push(
            await ask(
              `SELECT ${c.name} AS v, percentile_cont(0.5) WITHIN GROUP (ORDER BY n0) AS p FROM ${t.name} GROUP BY ${c.name}`,
            ),
          );
        if (order === 3)
          out.push(
            await ask(`SELECT min(${c.name})::text AS a, max(${c.name})::text AS b FROM ${t.name}`),
            await ask(`SELECT ${c.name}::text AS v FROM ${t.name} ORDER BY ${c.name} DESC LIMIT 4`),
          );
        const value = rows.length === 0 ? null : pick(rows)[c.name];
        if (typeof value === "string" && value.length < 5_000)
          for (const op of ["=", pick(["<", "<=", ">", ">="])])
            out.push(
              await ask(
                `SELECT count(*)::text AS a FROM ${t.name} WHERE ${c.name} ${op} ${lit(value)}::${type}`,
              ),
            );
        // Last, since a refusal ends its transaction.
        if (type === "DOUBLE PRECISION")
          out.push(await ask(`SELECT avg(${c.name}) AS avg FROM ${t.name}`));
      }
      return out.sort((a, b) => Number(a.rows === null) - Number(b.rows === null));
    };
    const probes = async (reader: Reader, many: number) => {
      if (tables.length > 0 && chance(0.3))
        for (const question of await questions(pick(tables)))
          await answered(reader, question, "now");
      for (const t of tables) {
        const rows = expected.get(t.name) ?? [];
        const key = t.key.join(", ");
        for (let k = 0; k < many; k++) {
          const row = rows.length === 0 || chance(0.2) ? null : pick(rows);
          if (t.key.length > 0) {
            const wanted = row === null ? null : t.key.map((name) => String(row[name]));
            const where = t.key
              .map(
                (name, i) =>
                  `${name} = ${wanted === null ? (name === "kb" ? "'none'" : String(int(next) + 1)) : name === "kb" ? lit(wanted[i] ?? "") : (wanted[i] ?? "")}`,
              )
              .join(" AND ");
            await agree(reader, `${selectAll(t)} WHERE ${where}`);
          }
          const c = t.columns.length === 0 ? null : pick(t.columns);
          if (c === null) continue;
          const kind = c.kind;
          await agree(
            reader,
            `SELECT count(*)::text AS a, count(${c.name})::text AS b FROM ${t.name} WHERE ${c.name} IS ${chance(0.5) ? "" : "NOT "}NULL`,
          );
          await agree(
            reader,
            `SELECT count(${c.name})::text AS n, count(*)::text AS a FROM ${t.name}`,
          );
          if (kind.order === 3)
            await agree(
              reader,
              `SELECT min(${c.name})::text AS a, max(${c.name})::text AS b FROM ${t.name}`,
            );
          if (kind.sum) await agree(reader, `SELECT sum(${c.name})::text AS s FROM ${t.name}`);
          if (kind.order === 0) continue;
          const value = row?.[c.name];
          if (typeof value !== "string" || value.length > 5_000) continue;
          const v = `${lit(value)}::${kind.type}`;
          const select = `SELECT ${key === "" ? "" : `${t.key.map((name) => `${name}::text AS ${name}`).join(", ")}, `}${c.name}::text AS v FROM ${t.name}`;
          await agree(reader, `${select} WHERE ${c.name} = ${v}`);
          if (t.indexes.some((ix) => ix.includes(`(${c.name}`)))
            reach.reach("filter on an indexed column");
          if (kind.order >= 2) {
            await agree(reader, `${select} WHERE ${c.name} ${pick(["<", "<=", ">", ">="])} ${v}`);
            await agree(
              reader,
              `SELECT ${c.name}::text AS v FROM ${t.name} WHERE ${c.name} >= ${v} ORDER BY ${c.name} ${pick(["ASC", "DESC"])} LIMIT 5`,
            );
          }
        }
      }
    };

    // ── Full text: against a map of the words (PostgreSQL has no such search) ──────────────
    const WORDS = ["copper", "kettle", "grinder", "espresso", "origin", "barrel"];
    const notes = new Map<number, string>();
    const checkNotes = async (reader: Reader) => {
      const word = pick(WORDS);
      const found = (
        await reader.query<{ id: number }>(
          `SELECT id FROM notes WHERE MATCH(body) AGAINST $1 ORDER BY id`,
          [word],
        )
      ).rows();
      expect(
        found.map(({ id }) => id),
        `match ${word}\n${at()}`,
      ).toEqual(
        [...notes]
          .filter(([, body]) => body.split(" ").includes(word))
          .map(([id]) => id)
          .sort((a, b) => a - b),
      );
      expect(
        (
          await reader.query<{ id: number; body: string }>("SELECT id, body FROM notes ORDER BY id")
        ).rows(),
        at(),
      ).toEqual([...notes].map(([id, body]) => ({ id, body })).sort((a, b) => a.id - b.id));
    };

    // ── BYTEA (SQL cannot declare it) and defaults of the schema DSL: against a map ─────────
    interface Blob {
      b: string;
      o: string | null;
      f: string | null;
    }
    const blobs = new Map<number, Blob>();
    let filled = false;
    const hex = (value: unknown) =>
      value instanceof Uint8Array ? Buffer.from(value).toString("hex") : null;
    const blobTable = (withFill: boolean) =>
      schema([
        table("blobs", {
          id: column.integer().unique(),
          b: column.bytea(),
          o: column.bytea().nullable(),
          ...(withFill ? { f: column.bytea().backfill(new Uint8Array([7, 0, 255])) } : {}),
        }),
      ]);
    const checkBlobs = async (reader: Reader, how: string) => {
      const found = (
        await reader.query<{ id: number; b: Uint8Array; o: Uint8Array | null; f?: Uint8Array }>(
          "SELECT * FROM blobs ORDER BY id",
        )
      ).rows();
      const wanted = [...blobs].sort(([a], [b]) => a - b);
      expect(
        found.map((row) => row.id),
        `${how}\n${at()}`,
      ).toEqual(wanted.map(([id]) => id));
      for (const [k, [id, want]] of wanted.entries()) {
        const row = found[k];
        const got = { b: hex(row?.b), o: hex(row?.o), f: hex(row?.f) };
        if (got.b !== want.b || got.o !== want.o || (filled && got.f !== want.f))
          expect.fail(
            `${how}: blob ${String(id)} ${JSON.stringify(got).slice(0, 300)} not ${JSON.stringify(want).slice(0, 300)}\n${at()}`,
          );
      }
      const one = wanted.length === 0 ? null : pick(wanted);
      if (one !== null && one[1].b.length < 10_000) {
        const same = (
          await reader.query<{ id: number }>("SELECT id FROM blobs WHERE b = $1 ORDER BY id", [
            Buffer.from(one[1].b, "hex"),
          ])
        ).rows();
        expect(
          same.map((row) => row.id),
          `${how}\n${at()}`,
        ).toEqual(wanted.filter(([, blob]) => blob.b === one[1].b).map(([id]) => id));
      }
    };

    // ── A live query over the first table's rows ───────────────────────────────────────────
    let live: { check: () => Promise<void>; close: () => Promise<void> } | null = null;
    const openLive = () => {
      const t = tables.find((candidate) => candidate.key[0] === "id");
      if (t === undefined) return;
      const c = pick(t.columns);
      const sql = `SELECT id, n0, ${c.name}::text AS v FROM ${t.name} ORDER BY id`;
      const source = db.liveQuery<Rows[0] & object>(sql, []);
      const stop = source.subscribe(() => undefined);
      live = {
        check: async () => {
          if (!tables.includes(t) || !t.columns.includes(c)) {
            await live?.close();
            return;
          }
          const wanted = (await pg.query<Rows[0]>(sql)).rows.map((row) => JSON.stringify(row));
          let got: string[] = [];
          // A live query follows a commit; how soon depends on the machine's load.
          const began = performance.now();
          while (performance.now() - began < 60_000) {
            const cell = source.getSnapshot();
            if (cell.status === "error") {
              // A live query holds its whole result as objects: a large one may be refused.
              const bytes = wanted.reduce((sum, row) => sum + 512 + row.length, 0);
              if (bytes > capBytes / 8 && refusedForMemory(cell.error)) return;
              throw new Error(`live: ${String(cell.error)}\n${at()}`);
            }
            if (cell.status === "ready") {
              got = cell.rows.map((row) => JSON.stringify(row));
              if (got.length === wanted.length && got.every((row, k) => row === wanted[k])) {
                reach.reach("live query read");
                return;
              }
            }
            await sleep(5);
          }
          expect(got, `live ${sql}\n${at()}`).toEqual(wanted);
        },
        close: async () => {
          live = null;
          stop();
          await source.close();
        },
      };
      trace.push(`-- live ${sql}`);
    };

    const check = async (many = 1) => {
      await live?.check();
      await checkBlobs(db, "now");
      await same(db, expected, statements(), "now");
      await checkFamily(db, "now");
      await probes(db, many);
      await checkNotes(db);
      const report = await db.checkIntegrity();
      expect(report, at()).toMatchObject({ ok: true, storageOk: true, issues: [] });
    };

    // ── Foreign keys with actions ──────────────────────────────────────────────────────────
    const PAR = "SELECT id::text AS id, v FROM par",
      LOG = "SELECT k::text AS k, v FROM lg",
      CHI = "SELECT id::text AS id, p::text AS p, q::text AS q, v FROM chi";
    let family: Dump = new Map();
    let familyGap = false;
    /** Compares exact `(chi.id, lg.k)` until the first refused `INSERT INTO chi`, then maps them
     * by joint numeric rank so lawful sequence gaps after a refused statement (e.g. trigger-batch
     * fallback) do not fail comparison while preserving exact row order and trigger correspondence. */
    const canonicalFamily = (par: Rows, chi: Rows, lg: Rows): Dump => {
      if (!familyGap)
        return new Map([
          ["par", par],
          ["chi", chi],
          ["lg", lg],
        ]);
      const asText = (value: unknown): string | null =>
        typeof value === "string" || typeof value === "number" || typeof value === "bigint"
          ? String(value)
          : null;
      const ids = new Set<bigint>();
      for (const row of chi) {
        const text = asText(row.id);
        if (text !== null) ids.add(BigInt(text));
      }
      for (const row of lg) {
        const text = asText(row.k);
        if (text !== null) ids.add(BigInt(text));
      }
      const rank = new Map(
        [...ids]
          .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
          .map((value, i) => [String(value), String(i)]),
      );
      return new Map([
        ["par", par],
        [
          "chi",
          chi.map((row) => {
            const text = asText(row.id);
            return { ...row, id: text === null ? row.id : (rank.get(text) ?? row.id) };
          }),
        ],
        [
          "lg",
          lg.map((row) => {
            const text = asText(row.k);
            return { ...row, k: text === null ? row.k : (rank.get(text) ?? row.k) };
          }),
        ],
      ]);
    };
    const checkFamily = async (reader: Reader, how: string): Promise<void> => {
      const actual = canonicalFamily(
        (await reader.query<Rows[0]>(PAR)).rows(),
        (await reader.query<Rows[0]>(CHI)).rows(),
        (await reader.query<Rows[0]>(LOG)).rows(),
      );
      for (const name of ["par", "chi", "lg"] as const) {
        const got = sorted(actual.get(name) ?? []);
        const want = sorted(family.get(name) ?? []);
        if (got.length === want.length && got.every((row, k) => row === want[k])) continue;
        const missing = want.filter((row) => !got.includes(row)).slice(0, 2);
        const extra = got.filter((row) => !want.includes(row)).slice(0, 2);
        expect.fail(
          `${how} ${name}: ${String(got.length)} rows, not ${String(want.length)}\nmissing ${missing.join("\n").slice(0, 2500)}\nextra ${extra.join("\n").slice(0, 2500)}\n${at()}`,
        );
      }
    };
    const familyStep = async () => {
      const from = int(300);
      const sql = pick([
        `INSERT INTO par SELECT g, 'p' || g FROM generate_series(${String(from)}, ${String(from + 60)}) x(g) ON CONFLICT DO NOTHING`,
        `INSERT INTO chi(p, q, v) SELECT id, CASE WHEN id % 3 = 0 THEN id END, 'c' || id FROM par WHERE id >= ${String(from)} ORDER BY id`,
        `INSERT INTO chi(p, q, v) SELECT g, NULL, 'x' FROM generate_series(${String(from)}, ${String(from + 3)}) x(g)`,
        `DELETE FROM par WHERE id BETWEEN ${String(from)} AND ${String(from + 40)}`,
        `DELETE FROM par WHERE id % 7 = ${String(int(7))}`,
        `UPDATE par SET id = id + 1000 WHERE id BETWEEN ${String(from)} AND ${String(from + 5)}`,
        `UPDATE par SET v = 'w' || id WHERE id % 2 = 0`,
        familyGap
          ? `DELETE FROM chi WHERE p % 3 = ${String(int(3))}`
          : `DELETE FROM chi WHERE id % 3 = ${String(int(3))}`,
        familyGap
          ? `DELETE FROM lg WHERE v = ${int(2) === 0 ? "'INSERT'" : "'DELETE'"}`
          : `DELETE FROM lg WHERE k % 2 = ${String(int(2))}`,
      ]);
      const ok = await both(sql);
      if (!ok && sql.startsWith("INSERT INTO chi")) familyGap = true;
      family = canonicalFamily(
        (await pg.query<Rows[0]>(PAR)).rows,
        (await pg.query<Rows[0]>(CHI)).rows,
        (await pg.query<Rows[0]>(LOG)).rows,
      );
    };

    // ── Writing on both ───────────────────────────────────────────────────────────────────
    /** Runs `sql` here, then on PostgreSQL if it held; both refuse, or both do it. */
    const both = async (
      sql: string,
      run: Pick<MinnowDatabaseClient, "execute"> = db,
    ): Promise<boolean> => {
      trace.push(sql.length > 900 ? `${sql.slice(0, 900)}…` : sql);
      let failure: Error | null = null;
      try {
        await run.execute(sql);
      } catch (error) {
        failure = error instanceof Error ? error : new Error(String(error));
      }
      if (failure !== null && refusedForMemory(failure)) {
        if (!tight) throw new Error(`Refused at the roomy cap: ${String(failure)}\n${at()}`);
        trace.push(`-- refused: ${String(failure).slice(0, 200)}`);
        return false;
      }
      try {
        await pg.exec(sql);
      } catch (error) {
        if (failure === null)
          throw new Error(`Only PostgreSQL refuses: ${String(error)}\n${at()}`, { cause: error });
        trace.push("-- both refuse");
        return false;
      }
      if (failure !== null)
        throw new Error(`Only Minnow refuses: ${String(failure)}\n${at()}`, { cause: failure });
      return true;
    };
    const write = async (sql: string) => {
      const before = expected;
      const images: PreCrashSnapshot[] = [];
      if ((store === "sim" || store === "opfs") && chance(0.15)) {
        const p = 0.15;
        watch = (_, live) => {
          if (images.length < 3 && chanceBeside(p)) images.push(live.snapshotPreCrash());
        };
      }
      const wrote = await both(sql);
      watch = null;
      expected = await pgDump();
      for (const image of images) await crashed(image, [before, expected]);
      return wrote;
    };
    const beside = mulberry32(seed ^ 0xc4a5);
    const chanceBeside = (p: number) => beside() < p;

    /** A power loss at `image`: the reopened database holds one of `allowed`. */
    const crashed = async (image: PreCrashSnapshot, allowed: Dump[]) => {
      const after = FastSimDisk.crashedFrom(image, 1 + Math.floor(beside() * 1e9));
      const again = new FastSimDisk();
      again.epoch = after.epoch;
      for (const [name, file] of after.files) again.seedFile(name, file.current.slice());
      const core = new StorageCore(undefined, undefined, harnessOver(again));
      let other: Awaited<ReturnType<typeof openCore>>;
      try {
        other = await openCore(core);
      } catch (error) {
        throw new Error(`Open after power loss: ${String(error)}\n${at()}`, { cause: error });
      }
      reach.reach("power loss");
      try {
        for (const [k, want] of allowed.entries()) {
          try {
            await same(other.db, want, statements(), "after a power loss");
            break;
          } catch (error) {
            if (k === allowed.length - 1) throw error;
          }
        }
        expect(await other.db.checkIntegrity(), at()).toMatchObject({ ok: true, issues: [] });
        if (chanceBeside(0.5)) {
          await other.db.compact().catch(refusedCompaction);
          expect(await other.db.checkIntegrity(), at()).toMatchObject({ ok: true, issues: [] });
        }
      } finally {
        await other.owner.close();
      }
    };

    const newColumn = (name: string, kind = pick(TYPES)): Column => {
      const nulls = pick([0, 0, 2, 5, 1]);
      const special = kind.special === undefined || chance(0.4) ? null : pick(kind.special);
      if (big && kind.index === false && kind.type === "TEXT")
        return {
          name,
          kind,
          notNull: false,
          value:
            "CASE WHEN n % 400 = 7 THEN repeat(md5(n::text), 40000) WHEN n % 2 = 0 THEN 's' || n::text END",
        };
      const inner =
        special === null
          ? kind.value
          : `CASE WHEN n % 11 = 3 THEN ${special} ELSE ${kind.value} END`;
      return {
        name,
        kind,
        notNull: nulls === 0,
        value:
          nulls === 0
            ? inner
            : nulls === 1
              ? `CASE WHEN n % 400 < 390 THEN NULL ELSE ${inner} END`
              : `CASE WHEN n % ${String(nulls)} = 0 THEN NULL ELSE ${inner} END`,
      };
    };
    const keyValue: Record<string, string> = { id: "n", ka: "n % 50", kb: "'k' || n::text" };
    const insertSql = (t: Table, from: number, count: number, step = 1) =>
      `INSERT INTO ${t.name}(${[...t.key, ...t.columns.map((c) => c.name)].join(", ")}) SELECT ${[
        ...t.key.map((name) => keyValue[name] ?? "n"),
        ...t.columns.map((c) => c.value),
      ].join(
        ", ",
      )} FROM generate_series(${String(from)}, ${String(from + (count - 1) * step)}, ${String(step)}) x(n)`;

    let made = 0;
    const createTable = async () => {
      const name = `t${String(++made)}`;
      const shape = pick([["id"], ["id"], ["ka", "kb"], []] as const);
      const t: Table = {
        name,
        key: shape,
        columns: [
          { name: "n0", kind: need(TYPES[2]), notNull: true, value: "n" },
          ...Array.from({ length: 1 + int(big ? 2 : 7) }, (_, k) => newColumn(`c${String(k)}`)),
        ],
        indexes: [],
      };
      const declared = [
        ...t.key.map(
          (k) =>
            `${k} ${k === "kb" ? "TEXT" : "INTEGER"}${t.key.length === 1 ? " PRIMARY KEY" : " NOT NULL"}`,
        ),
        ...t.columns.map((c) => `${c.name} ${c.kind.type}${c.notNull ? " NOT NULL" : ""}`),
        ...(t.key.length > 1 ? [`PRIMARY KEY (${t.key.join(", ")})`] : []),
      ];
      if (await both(`CREATE TABLE ${name}(${declared.join(", ")})`)) tables.push(t);
      expected = await pgDump();
    };
    const createIndex = async (t: Table) => {
      const able = t.columns.filter((c) => c.kind.index !== false);
      if (able.length === 0) return;
      const first = pick(able),
        second = pick(able);
      const name = `x${String(++made)}`;
      const list =
        first !== second && chance(0.3)
          ? `(${first.name}, ${second.name})`
          : chance(0.2)
            ? `(${first.name} DESC)`
            : `(${first.name})`;
      const unique = chance(0.2) ? "UNIQUE " : "";
      if (await both(`CREATE ${unique}INDEX ${name} ON ${t.name} ${list}`))
        t.indexes.push(`${name} ${list} ${unique}`);
    };
    // Now and then more rows than one group holds (65,536), and values past a megabyte.
    let large = big ? 1 : 0;
    const count = () => (large-- > 0 ? 70_000 : pick([1, 3, 20, 90, 300, 300, 900]));
    const predicate = () =>
      pick([
        () => `n0 % ${String(2 + int(6))} = ${String(int(2))}`,
        () => `n0 >= ${String(int(next))}`,
        () => `n0 < ${String(int(next))}`,
        () => `n0 BETWEEN ${String(int(next))} AND ${String(int(next) + 200)}`,
        () => `n0 = ${String(int(next))}`,
        () => "n0 % 20 <> 0",
      ])();

    const readers: Array<{ finish: () => Promise<void> }> = [];
    const openReader = async (about: Table | null = null) => {
      const asked = tables.length === 0 ? [] : await questions(about ?? pick(tables));
      const want = expected,
        reads = statements(),
        opened = trace.length;
      if (about !== null || chance(0.5) || tables.length === 0) {
        let release!: () => void;
        const gate = new Promise<void>((resolve) => (release = resolve));
        let ready!: () => void;
        const started = new Promise<void>((resolve) => (ready = resolve));
        const work = db.transaction(
          async (tx) => {
            try {
              await tx.query("SELECT 1 AS one FROM notes0 LIMIT 1");
            } finally {
              ready();
            }
            await gate;
            await same(tx, want, reads, `snapshot opened at line ${String(opened)}`);
            reach.reach("old snapshot read");
            for (const question of asked) {
              await answered(tx, question, `snapshot opened at line ${String(opened)}`);
              if (question.rows === null) break;
            }
          },
          { readOnly: true },
        );
        work.catch(() => undefined);
        readers.push({
          finish: async () => {
            release();
            await work.catch((error: unknown) => {
              // A statement both engines refuse ends the transaction.
              if (asked.some(({ rows }) => rows === null) && !String(error).includes("seed "))
                return;
              throw error;
            });
          },
        });
        return started;
      }
      const [name, sql] = pick(reads);
      const cursor = db.cursor<Rows[0]>(sql, [], { prefetchBytes: 512 });
      const seen: Rows = [];
      readers.push({
        finish: async () => {
          for (;;) {
            const frame = await cursor.next();
            if (frame.done === true) break;
            seen.push(...frame.value.rows());
          }
          reach.reach("old cursor read");
          expect(
            sorted(seen),
            `cursor on ${name} opened at line ${String(opened)}\n${at()}`,
          ).toEqual(sorted(want.get(name) ?? []));
        },
      });
      return cursor.next().then((frame) => {
        if (frame.done !== true) seen.push(...frame.value.rows());
      });
    };
    const finishReaders = async () => {
      for (const reader of readers.splice(0)) await reader.finish();
    };

    const maintenance = () => owner.core.harness.path.maintenance;
    /** Where each stored row group is, and whether it has deleted rows. */
    const groupPlaces = () => {
      const view = owner.core.harness.path.pin({ label: "groups" });
      try {
        const places = new Map<string, { readonly at: number; readonly deleted: boolean }>();
        for (const { id } of view.catalog.tables) {
          const { groups } = view.internalTable(id).tableView;
          for (let g = 0; g < groups.count; g++) {
            const { groupId, root, deletions } = groups.get(g);
            places.set(`${String(id)}/${String(groupId)}`, {
              at: root.extent.offset + root.offset,
              deleted: deletions !== null,
            });
          }
        }
        return places;
      } finally {
        view.release();
      }
    };
    const compact = async (whole = false) => {
      const images: PreCrashSnapshot[] = [];
      const p = pick([0.02, 0.1, 0.3]);
      if (store === "sim" || store === "opfs")
        watch = (_, live) => {
          if (images.length < 4 && chanceBeside(p)) images.push(live.snapshotPreCrash());
        };
      const abort = !whole && chance(0.2) ? new AbortController() : null;
      if (abort !== null) {
        const ms = pick([0, 1, 3, 8]);
        setTimeout(() => abort.abort(), ms);
      }
      const only = !whole && chance(0.15) && tables.length > 0 ? pick(tables).name : null;
      const before = groupPlaces();
      try {
        const report = await db.compact({
          ...(only === null ? {} : { tableName: only }),
          ...(abort === null ? {} : { signal: abort.signal }),
        });
        trace.push(`-- compact(${only ?? ""}) ${JSON.stringify(report)}`);
        if (report.groupsRewritten > 0) reach.reach("row groups rewritten");
        if (report.groupsRelocated > 0) reach.reach("row groups moved lower");
        for (const [id, { at: place, deleted }] of groupPlaces())
          if (deleted && before.has(id) && before.get(id)?.at !== place)
            reach.reach("row group with deleted rows moved");
        if (report.groupsDropped > 0) reach.reach("empty row groups dropped");
        if (report.indexRunsMerged > 0) reach.reach("index runs merged");
      } catch (error) {
        if (abort?.signal.aborted !== true && !excusedRefusal(error))
          throw new Error(`compact: ${String(error)}\n${at()}`, { cause: error });
        trace.push(`-- compact(${only ?? ""}) threw ${String(error).slice(0, 200)}`);
      } finally {
        watch = null;
      }
      for (const image of images) await crashed(image, [expected]);
    };

    /** Runs maintenance that changes no row, with a power loss at some of its storage steps. */
    const quietly = async (work: () => Promise<unknown>) => {
      const images: PreCrashSnapshot[] = [];
      if ((store === "sim" || store === "opfs") && chance(0.5))
        watch = (_, live) => {
          if (images.length < 3 && chanceBeside(0.1)) images.push(live.snapshotPreCrash());
        };
      try {
        await work();
      } finally {
        watch = null;
      }
      for (const image of images) await crashed(image, [expected]);
    };
    /**
     * An idle database settles (access/write-path.ts, "Idle maintenance": one no-change root,
     * then no timers), also beside a reader that holds retired space.
     */
    const settles = async () => {
      const { path, space } = owner.core.harness;
      for (let round = 0; ; round++) {
        const before = path.maintenance.idlePublishes;
        await sleep(2.5 * IDLE_FLUSH_MS);
        if (path.maintenance.idlePublishes === before) break;
        if (round === 12) expect.fail(`still publishing while idle\n${at()}`);
      }
      const { waitingBytes, dataBytes } = space.stats;
      if (waitingBytes > Math.max(idleGarbageBytes, 0.05 * dataBytes))
        reach.reach("settled beside a reader");
    };
    const steps: Record<string, () => Promise<unknown>> = {
      async settle() {
        // Often beside a snapshot that holds the space the compaction gives back.
        if (!tight && chance(0.7)) {
          if (readers.length === 0) {
            trace.push("-- reader");
            await openReader();
          }
          await write(`DELETE FROM ${pick(tables).name} WHERE n0 % 20 <> 0`);
          await compact(true);
        }
        trace.push("-- settle");
        await settles();
      },
      async insert() {
        const t = pick(tables),
          rows = count();
        if (await write(insertSql(t, next, rows))) next += rows;
      },
      async again() {
        // Rows of numbers used before: a deleted key comes back, a live one is refused.
        const t = pick(tables);
        await write(
          `${insertSql(t, 1 + int(next), count(), 1 + int(5))}${t.key.length > 0 && chance(0.8) ? " ON CONFLICT DO NOTHING" : ""}`,
        );
      },
      async upsert() {
        const t = tables.find((candidate) => candidate.key.length > 0);
        if (t === undefined) return;
        const c = pick(t.columns);
        await write(
          `${insertSql(t, 1 + int(next), count())} ON CONFLICT (${t.key.join(", ")}) DO UPDATE SET ${c.name} = EXCLUDED.${c.name}, n0 = EXCLUDED.n0`,
        );
      },
      async delete() {
        await write(`DELETE FROM ${pick(tables).name} WHERE ${predicate()}`);
      },
      async update() {
        const t = pick(tables),
          c = pick(t.columns);
        const value = c.value.replaceAll(/\bn\b/gu, `(n0 + ${String(int(50))})`);
        await write(`UPDATE ${t.name} SET ${c.name} = ${value} WHERE ${predicate()}`);
      },
      async rekey() {
        const t = pick(tables);
        if (t.key[0] !== "id") return;
        await write(
          `UPDATE ${t.name} SET id = id + ${String(1_000_000 + int(3))} WHERE ${predicate()}`,
        );
      },
      async transaction() {
        const t = pick(tables),
          u = pick(tables);
        const rows = count();
        const undo = chance(0.4),
          savepoint = chance(0.4);
        const list = [
          insertSql(t, next, rows),
          ...(savepoint ? ["SAVEPOINT s"] : []),
          `DELETE FROM ${u.name} WHERE ${predicate()}`,
          insertSql(u, next + rows, 5),
          ...(savepoint ? [pick(["ROLLBACK TO SAVEPOINT s", "RELEASE SAVEPOINT s"])] : []),
          // (PostgreSQL checks a unique index after each row, Minnow at the end of the statement.)
          `UPDATE ${t.name} SET n0 = ${t.indexes.some((ix) => /\bn0\b.*UNIQUE/u.test(ix)) ? "n0" : "n0 + 1"} WHERE ${predicate()}`,
        ];
        next += rows + 5;
        const stop = new Error("undone");
        trace.push("BEGIN");
        await pg.exec("BEGIN");
        try {
          await db.transaction(async (tx) => {
            for (const sql of list) if (!(await both(sql, tx))) throw stop;
            if (undo) throw stop;
          });
          await pg.exec("COMMIT");
          trace.push("COMMIT");
        } catch (error) {
          await pg.exec("ROLLBACK");
          if (error !== stop && !(tight && refusedForMemory(error))) throw error;
          trace.push("ROLLBACK");
          reach.reach("transaction undone");
        }
        expected = await pgDump();
      },
      async addColumn() {
        const t = pick(tables);
        const kind = pick(chance(0.3) ? LARGE_DEFAULTS : TYPES);
        const c = newColumn(`a${String(++made)}`, kind);
        const value = pick(kind.fill);
        const fill = chance(0.7) ? ` DEFAULT ${value}` : "";
        c.notNull = fill !== "" && c.notNull;
        if (
          await write(
            `ALTER TABLE ${t.name} ADD COLUMN ${c.name} ${kind.type}${fill}${c.notNull ? " NOT NULL" : ""}`,
          )
        ) {
          t.columns.push(c);
          expected = await pgDump();
          if (fill !== "") reach.reach("column added with a default");
          if (fill !== "" && value !== kind.fill[0])
            reach.reach("column added with a computed default");
          // The rows stored without the column take its default when a compaction rewrites them.
          if (fill !== "" && chance(0.5)) {
            await write(`DELETE FROM ${t.name} WHERE ${predicate()}`);
            await compact(true);
          }
        }
      },
      async dropColumn() {
        const t = pick(tables);
        const able = t.columns.filter((c) => c.name !== "n0");
        if (able.length < 2) return;
        const c = pick(able);
        if (t.indexes.some((ix) => new RegExp(`\\b${c.name}\\b`, "u").test(ix))) return;
        t.columns = t.columns.filter((other) => other !== c);
        await write(`ALTER TABLE ${t.name} DROP COLUMN ${c.name}`);
        reach.reach("column dropped");
      },
      async index() {
        await createIndex(pick(tables));
      },
      async dropIndex() {
        const t = pick(tables),
          ix = t.indexes.pop();
        if (ix !== undefined) await both(`DROP INDEX ${ix.split(" ")[0] ?? ""}`);
      },
      async createTable() {
        if (tables.length < 4) await createTable();
      },
      async dropTable() {
        if (tables.length < 3) return;
        const t = pick(tables);
        tables.splice(tables.indexOf(t), 1);
        await write(`DROP TABLE ${t.name}`);
      },
      async truncate() {
        await write(`TRUNCATE ${pick(tables).name}`);
      },
      compact,
      async recycle() {
        trace.push("-- recycleLog");
        await quietly(() => owner.core.harness.path.recycleLog());
      },
      async wait() {
        const before = maintenance().compactions;
        const ms = pick([2, 10, 40, 80]);
        await quietly(() => sleep(ms));
        trace.push(`-- wait: ${String(maintenance().compactions - before)} compactions`);
      },
      async reindex() {
        trace.push("-- reindex");
        try {
          await db.reindex();
          reach.reach("reindexed");
        } catch (error) {
          if (!excusedRefusal(error)) throw error;
        }
      },
      async reader() {
        if (readers.length < 2 && !tight) {
          trace.push("-- reader");
          await openReader();
        }
      },
      /**
       * As many rows without a value as a snapshot sees with one, in the same group: the counts
       * of the group must not pass for counts of what the snapshot sees.
       */
      async nulls() {
        if (readers.length > 1 || tight || tables.length > 5) return;
        const orderable = TYPES.filter(({ order }) => order === 3);
        const t: Table = {
          name: `t${String(++made)}`,
          key: ["id"],
          columns: [
            { name: "n0", kind: need(TYPES[2]), notNull: true, value: "n" },
            ...[OVERFLOWING, DISTINCT_WIDE, pick(orderable)].map((kind, k) => ({
              name: `c${String(k)}`,
              kind,
              notNull: false,
              value: kind.value,
            })),
          ],
          indexes: [],
        };
        await both(
          `CREATE TABLE ${t.name}(id INTEGER PRIMARY KEY, ${t.columns.map((c) => `${c.name} ${c.kind.type}`).join(", ")})`,
        );
        tables.push(t);
        const rows = pick([4, 900, 900]);
        await write(insertSql(t, next, rows));
        trace.push("-- reader");
        await openReader(t);
        await write(
          `INSERT INTO ${t.name}(id, n0) SELECT n, n FROM generate_series(${String(next + rows)}, ${String(next + 2 * rows - 1)}) x(n)`,
        );
        next += 2 * rows;
        await compact();
        await finishReaders();
        reach.reach("as many NULLs in a group as a snapshot sees rows");
      },
      finishReaders,
      async reopen() {
        await finishReaders();
        const relive = live !== null;
        await live?.close();
        expect(maintenance().lastCompactionFailure ?? "memory", at()).toMatch(/memory/iu);
        if (store === "memory" || store === "indexeddb" ? chance(0.4) : false) {
          trace.push("-- crash");
          await owner.core.harness.abandon();
          ({ owner, db } = await openCore(owner.core));
          if (relive) openLive();
          return;
        }
        trace.push("-- reopen");
        await owner.close();
        if (chance(0.3)) {
          const plain = await MinnowDatabase.open({
            backend: owner.core.harness.backend,
            memoryLimitBytes: 64 << 20,
          });
          try {
            await same(plain, expected, statements(), "as the public database");
            await plain.compact();
            await same(plain, expected, statements(), "compacted as the public database");
            await checkBlobs(plain, "compacted as the public database");
            const target = new MemoryBackend();
            let copy = await MinnowDatabase.open({ backend: target, memoryLimitBytes: 64 << 20 });
            try {
              await copy.importSnapshot(await plain.exportSnapshot());
              await copy.close();
              copy = await MinnowDatabase.open({ backend: target, memoryLimitBytes: 64 << 20 });
              await same(copy, expected, statements(), "imported");
              await copy.compact();
              await same(copy, expected, statements(), "imported and compacted");
              await checkBlobs(copy, "imported and compacted");
              expect(await copy.checkIntegrity(), at()).toMatchObject({ ok: true, issues: [] });
              reach.reach("exported and imported");
            } finally {
              await copy.close();
            }
          } finally {
            await plain.close();
          }
          trace.push("-- opened, compacted and exported as the public database");
        }
        ({ owner, db } = await openCore(owner.core));
        if (relive) openLive();
      },
      family: familyStep,
      async live() {
        if (live === null && !tight) openLive();
        else await live?.close();
      },
      async blob() {
        trace.push("-- blobs");
        const bytes = () => {
          const out = new Uint8Array(pick([0, 1, 3, 40, 40, 300, 300, 66_000]));
          for (let k = 0; k < out.length; k++) out[k] = int(3) === 0 ? 0 : int(256);
          return out;
        };
        if (!filled && chance(0.2)) {
          await db.migrate(blobTable(true));
          filled = true;
          for (const blob of blobs.values()) blob.f = "0700ff";
        }
        if (chance(0.4)) {
          const m = 2 + int(4),
            r = int(2);
          await db.execute(`DELETE FROM blobs WHERE id % ${String(m)} = ${String(r)}`);
          for (const id of [...blobs.keys()]) if (id % m === r) blobs.delete(id);
          return;
        }
        const rows = [...new Set(Array.from({ length: 1 + int(30) }, () => int(400)))].map(
          (id) => ({
            id,
            b: bytes(),
            o: chance(0.5) ? null : bytes(),
            ...(filled ? { f: bytes() } : {}),
          }),
        );
        try {
          await db.upsert("blobs", rows);
        } catch (error) {
          if (tight && refusedForMemory(error)) return;
          throw error;
        }
        for (const row of rows)
          blobs.set(row.id, {
            b: hex(row.b) ?? "",
            o: hex(row.o),
            f: filled ? hex((row as { f?: Uint8Array }).f) : null,
          });
      },
      async note() {
        const upsert = async (ids: Iterable<number>) => {
          for (const id of new Set(ids)) {
            const body = Array.from({ length: 1 + int(4) }, () => pick(WORDS)).join(" ");
            await db.execute(
              "INSERT INTO notes VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
              [id, body],
            );
            notes.set(id, body);
          }
          trace.push("-- notes");
        };
        const some = () => Array.from({ length: 1 + int(40) }, () => 1 + int(200));
        const deleteBelow = async (below: number) => {
          await db.execute("DELETE FROM notes WHERE id < $1", [below]);
          for (const id of [...notes.keys()]) if (id < below) notes.delete(id);
          trace.push(`-- notes below ${String(below)} deleted`);
        };
        if (chance(0.5)) return upsert(some());
        if (tight || chance(0.5)) return deleteBelow(int(200));
        // A group of a table with a full-text index keeps its deleted rows when it moves: into the
        // space of a table stored before it, and dropped since.
        await db.execute("CREATE TABLE low(id INTEGER PRIMARY KEY, v TEXT)");
        const filler = Array.from({ length: 25_000 }, () => (1e8 + int(9e8)).toString(16));
        await db.execute("INSERT INTO low VALUES (1, $1)", [filler.join("")]);
        await compact(true);
        await upsert([...some(), ...some()]);
        await compact(true);
        await deleteBelow(40 + int(120));
        await db.execute("DROP TABLE low");
        await compact(true);
      },
    };
    /** How often each step is drawn. */
    const weights = {
      insert: 3,
      again: 2,
      upsert: 1,
      delete: 4,
      update: 2,
      rekey: 1,
      transaction: 2,
      addColumn: 2,
      dropColumn: 1,
      index: 1,
      dropIndex: 1,
      createTable: 1,
      dropTable: 1,
      truncate: 1,
      compact: 5,
      recycle: 3,
      wait: 3,
      reindex: 1,
      settle: 1,
      nulls: 1,
      reader: 3,
      finishReaders: 2,
      reopen: 2,
      note: 2,
      family: 3,
      blob: 2,
      live: 1,
    };
    const weighted = Object.entries(weights).flatMap(([name, times]) =>
      Array.from({ length: times }, () => name),
    );

    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    try {
      await both("CREATE TYPE gen_mood AS ENUM ('sad','ok','happy')");
      await db.execute("CREATE TABLE notes0 (id INTEGER PRIMARY KEY)");
      await db.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
      if (chance(0.6)) {
        const def = owner.core.harness.path.catalog.tableByName("notes");
        const body = def?.columns.find((c) => c.name === "body");
        if (def === undefined || body === undefined) throw new Error("no notes");
        const { id: ftsId, ...input } = ftsDef(1, def.id, body.id);
        void ftsId;
        await owner.core.write((s) => s.changeCatalog({ kind: "createFts", fts: input }));
        reach.reach("full-text index");
      }
      await db.migrate(blobTable(false));
      await both("CREATE TABLE par(id INTEGER PRIMARY KEY, v TEXT)");
      await both(
        "CREATE TABLE chi(id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, p INTEGER NOT NULL REFERENCES par(id) ON DELETE CASCADE ON UPDATE CASCADE, q INTEGER REFERENCES par(id) ON DELETE SET NULL, v TEXT)",
      );
      await both("CREATE TABLE lg(k BIGINT, v TEXT)");
      for (const [event, row] of [
        ["INSERT", "NEW"],
        ["UPDATE", "NEW"],
        ["DELETE", "OLD"],
      ] as const) {
        const body = `INSERT INTO lg(k, v) VALUES (${row}.id, ${lit(event)});`;
        const head = `CREATE TRIGGER log_${event.toLowerCase()} AFTER ${event} ON chi FOR EACH ROW`;
        await db.execute(`${head} BEGIN ${body} END`);
        await pg.exec(
          `CREATE FUNCTION log_${event}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body} RETURN NULL; END $$; ${head} EXECUTE FUNCTION log_${event}()`,
        );
      }
      await createTable();
      await createTable();
      for (let step = 0; step < STEPS; step++) {
        const name = pick(weighted);
        if (tables.length === 0) await createTable();
        try {
          await steps[name]?.();
        } catch (error) {
          if (error instanceof Error && !error.message.includes(`seed ${String(seed)}`))
            throw new Error(`${name}: ${error.stack ?? String(error)}\n${at()}`, { cause: error });
          throw error;
        }
        try {
          await check();
        } catch (error) {
          if (!(tight && refusedForMemory(error))) throw error;
        }
      }
      await finishReaders();
      await steps.compact?.();
      await check(3);
    } finally {
      for (const reader of readers.splice(0)) await reader.finish().catch(() => undefined);
      await (live as { close: () => Promise<void> } | null)?.close();
      await owner.close();
    }
  });
