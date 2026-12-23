/**
 * `IN` with short and long lists of constants: on encoded pages (page/select.ts), in the in-memory
 * kernel (exec/kernels/logic.ts) and as index keys. PostgreSQL's rows, whatever finds a value in the
 * list; and a list a hundred times as long must not make a scan a hundred times as slow.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { observeIndexReads } from "../exec/index-access.js";
import { createReach, IN_KEYS_REACH, IN_LIST_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const day = (n: number) => new Date(Date.UTC(2024, 0, 1 + n)).toISOString();
const quoted = (value: string) => `'${value}'`;

/** What each column holds for a number; `_few` columns get few numbers, `_many` columns many. */
const COLUMNS: ReadonlyArray<{ name: string; type: string; of: (n: number) => string }> = [
  { name: "i", type: "INT", of: (n) => String(n - 40) },
  // Past 2^53, where neighbours round to one double.
  { name: "b", type: "BIGINT", of: (n) => String(9007199254740990n + BigInt(n)) },
  {
    name: "f",
    type: "DOUBLE PRECISION",
    of: (n) => (n % 9 === 0 ? quoted("NaN") : `${String(n)}.5`),
  },
  { name: "d", type: "NUMERIC", of: (n) => `${String(n)}.5${n % 2 === 0 ? "0" : ""}` },
  { name: "w", type: "NUMERIC", of: (n) => `${String(n + 1)}12345678901234567890.25` },
  { name: "s", type: "TEXT", of: (n) => quoted(`${n % 5 === 0 ? "é" : "k"}${String(n)}`) },
  {
    name: "u",
    type: "UUID",
    of: (n) => quoted(`00000000-0000-4000-8000-${String(n).padStart(12, "0")}`),
  },
  { name: "a", type: "DATE", of: (n) => quoted(day(n).slice(0, 10)) },
  { name: "t", type: "TIMESTAMPTZ", of: (n) => quoted(day(n)) },
];

const query = fc.record({
  column: fc.nat({ max: COLUMNS.length - 1 }),
  many: fc.boolean(),
  /** The list's values by number: some are in the table, some are not, some come twice. */
  values: fc.oneof(
    fc.array(fc.nat(900), { minLength: 1, maxLength: 4 }),
    fc.array(fc.nat(900), { minLength: 40, maxLength: 200 }),
  ),
  withNull: fc.boolean(),
  negated: fc.boolean(),
  shape: fc.constantFrom("where", "where", "output", "or", "values", "parameters"),
});

describe("against PostgreSQL", () => {
  let pg: PGlite;
  let core: StorageCore;
  beforeAll(async () => {
    pg = new PGlite();
    await pg.waitReady;
    await pg.exec("SET TIME ZONE 'UTC'");
  }, 60_000);
  afterEach(async () => {
    await core.close();
  });
  afterAll(async () => {
    await pg.close();
  });

  /** One row: every column NULL now and then, else one of 7 or one of 797 values. */
  function row(id: number): string {
    const cells = COLUMNS.flatMap(({ of }, at) => [
      (id + at) % 13 === 0 ? "NULL" : of((id * (at + 3)) % 7),
      (id + at) % 17 === 0 ? "NULL" : of((id * 31 * (at + 1)) % 797),
    ]);
    return `(${[String(id), ...cells].join(", ")})`;
  }

  async function load(stored: boolean): Promise<void> {
    const columns = COLUMNS.flatMap(({ name, type }) => [
      `${name}_few ${type}`,
      `${name}_many ${type}`,
    ]);
    const statements = [`CREATE TABLE r (id INT PRIMARY KEY, ${columns.join(", ")})`];
    for (const from of [0, 300, 600]) {
      const rows = Array.from({ length: 300 }, (_, k) => row(from + k));
      statements.push(`INSERT INTO r VALUES ${rows.join(", ")}`);
    }
    await pg.exec("DROP TABLE IF EXISTS r");
    for (const sql of statements) {
      await pg.exec(sql);
      await core.execute(sql);
    }
    if (stored) await core.harness.path.recycleLog();
  }

  it.each(
    seedsFor("next-in-list", [0x0d01, 0x0d02]).flatMap((seed) => [
      { seed, stored: false },
      { seed, stored: true },
    ]),
  )(
    "selects PostgreSQL's rows (seed $seed, stored rows: $stored)",
    async ({ seed, stored }) => {
      const reach = createReach<string>("IN lists", IN_LIST_REACH);
      core = await new StorageCore().open();
      await load(stored);
      await fc.assert(
        fc.asyncProperty(query, async (q) => {
          reach.beginHistory();
          const chosen = COLUMNS[q.column];
          if (chosen === undefined) throw new RangeError("No such column");
          const { name, type, of } = chosen;
          const column = `${name}_${q.many ? "many" : "few"}`;
          const items = q.values.map((n) => of(q.many ? n : n % 11));
          const parameters: string[] = [];
          const list = items.map((item) => {
            if (q.shape !== "parameters") return `${item}::${type}`;
            parameters.push(item.replaceAll("'", ""));
            return `$${String(parameters.length)}::text::${type}`;
          });
          if (q.withNull) list.push(`NULL::${type}`);
          const not = q.negated ? "NOT " : "";
          const test = `${column} ${not}IN (${list.join(", ")})`;
          const either = list.map((item) => `${column} = ${item}`).join(" OR ");
          const values = list.map((item) => `(${item})`).join(", ");
          const sql = {
            where: `SELECT id FROM r WHERE ${test} ORDER BY id`,
            parameters: `SELECT id FROM r WHERE ${test} ORDER BY id`,
            output: `SELECT id, ${test} AS x FROM r ORDER BY id`,
            or: `SELECT id FROM r WHERE ${not}(${either}) ORDER BY id`,
            values: `SELECT id FROM r WHERE ${column} ${not}IN (SELECT x FROM (VALUES ${values}) v(x)) ORDER BY id`,
          }[q.shape];
          const result = await core.execute(sql, parameters);
          if (!("batches" in result)) throw new Error("Expected rows");
          const { rows } = await pg.query<Record<string, unknown>>(sql, parameters);
          expect(oracleRows(result), sql).toEqual(rows);

          const length = q.values.length > 4 ? "long" : "short";
          reach.reach(`${length}: ${q.shape}`);
          reach.reach(`${length}: ${name}`);
          if (q.withNull) reach.reach(`${length}: NULL listed`);
          if (q.negated) reach.reach(`${length}: NOT IN`);
          if (rows.length > 0 && rows.length < 900) reach.reach(`${length}: some rows`);
        }),
        { seed, numRuns: 400 },
      );
      reach.assertReached();
    },
    240_000,
  );
});

/** More keys than are compared with each other, few enough of the table's rows to look up. */
it.each(seedsFor("next-in-list-keys", [0x0d11]))(
  "reads each row of many keys once (seed %i)",
  async (seed) => {
    const core = await new StorageCore().open();
    try {
      await core.execute(
        "CREATE TABLE k (id INT PRIMARY KEY, v INT NOT NULL, w INT NOT NULL, s TEXT)",
      );
      await core.execute(
        "INSERT INTO k SELECT g, g % 37500, g % 2500, 'text' || g FROM generate_series(0, 149999) g",
      );
      await core.execute("CREATE INDEX k_v ON k (v)");
      await core.execute("CREATE INDEX k_w ON k (w)");
      await core.harness.path.recycleLog();
      const reach = createReach<string>("IN keys", IN_KEYS_REACH);
      let looked = 0;
      let scans = 0;
      observeIndexReads({
        take: (count) => count,
        read: () => looked++,
        counted: () => looked++,
        scanned: () => scans++,
      });
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            // Some of them come twice, and some are not in the table.
            keys: fc.array(fc.nat(80), { minLength: 17, maxLength: 32 }),
            spread: fc.constantFrom(1, 767),
            // One row, 4 and 60 rows for a key: 32 keys of 60 find more than a scan is worth.
            column: fc.constantFrom("id", "v", "w"),
            parameters: fc.boolean(),
            shape: fc.constantFrom("rows", "count", "limit", "update"),
            limit: fc.integer({ min: 1, max: 60 }),
          }),
          async ({ keys, spread, column, parameters, shape, limit }) => {
            reach.beginHistory();
            const values = keys.map((key) => key * spread);
            const list = values.map((value, at) => (parameters ? `$${String(at + 1)}` : value));
            const where = `WHERE ${column} IN (${list.join(", ")})`;
            const per = { id: 150000, v: 37500, w: 2500 }[column];
            const wanted = Array.from({ length: 150000 / per }, (_, k) =>
              [...new Set(values)].filter((value) => value < per).map((value) => value + k * per),
            )
              .flat()
              .sort((a, b) => a - b);
            const run = async (sql: string) => {
              const before = looked;
              const scansBefore = scans;
              const result = await core.execute(sql, parameters ? values : []);
              const got = "batches" in result ? result : result.returning;
              if (got === undefined) throw new Error("Expected rows");
              if (scans > scansBefore) reach.reach(`${shape}: by a scan after all`);
              return { rows: oracleRows(got), looked: looked > before };
            };
            let indexed = false;
            if (shape === "count") {
              const got = await run(`SELECT count(*) AS n FROM k ${where}`);
              expect(Number(got.rows[0]?.n)).toBe(wanted.length);
              indexed = got.looked;
            } else if (shape === "update") {
              const got = await run(`UPDATE k SET s = s ${where} RETURNING id, s`);
              expect(got.rows.map(({ id }) => Number(id)).sort((a, b) => a - b)).toEqual(wanted);
            } else {
              const page = shape === "limit" ? ` LIMIT ${String(limit)}` : "";
              const got = await run(`SELECT id, s FROM k ${where}${page}`);
              const ids = got.rows.map(({ id }) => Number(id));
              expect(got.rows.map(({ s }) => s)).toEqual(ids.map((id) => `text${String(id)}`));
              expect(new Set(ids).size).toBe(ids.length);
              expect(ids.every((id) => wanted.includes(id))).toBe(true);
              expect(ids.length).toBe(
                shape === "limit" ? Math.min(limit, wanted.length) : wanted.length,
              );
              indexed = got.looked;
            }
            // Many rows, fewer than the lookup finds worth a scan (`lookupLimits`).
            if (indexed && wanted.length > 512) reach.reach(`${shape}: rows of keys gathered`);
            if (new Set(values).size < values.length) reach.reach(`${shape}: a key twice`);
            if (indexed) reach.reach(`${shape} of ${column}: from the index`);
          },
        ),
        { seed, numRuns: 150 },
      );
      reach.assertReached();
    } finally {
      observeIndexReads(null);
      await core.close();
    }
  },
  120_000,
);

// A list costs what its keys and their rows do, until a scan costs less (`lookupLimits`).
it("reads by index until a scan is sooner", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE k (id INT PRIMARY KEY, v INT NOT NULL, s TEXT NOT NULL)");
    await core.execute(
      "INSERT INTO k SELECT g, g % 6000, 'text' || g FROM generate_series(0, 59999) g",
    );
    await core.execute("CREATE INDEX k_v ON k (v)");
    await core.harness.path.recycleLog();
    core.useStoredStatistics();
    let scans = 0;
    observeIndexReads({ take: (rows) => rows, read: () => undefined, scanned: () => scans++ });
    for (const [column, keys, scanned] of [
      ["id", 42, false],
      ["id", 400, false],
      ["id", 401, true],
      ["v", 60, false],
      ["v", 61, true],
    ] as const) {
      scans = 0;
      const values = Array.from({ length: keys }, (_, k) => k * 13);
      const result = await core.execute(`SELECT id, s FROM k WHERE ${column} = ANY($1)`, [values]);
      if (!("batches" in result)) throw new Error("Expected rows");
      expect(oracleRows(result)).toHaveLength(column === "id" ? keys : 10 * keys);
      expect(scans > 0, `${column}, ${String(keys)} keys`).toBe(scanned);
    }
    // A few of the rows are found sooner by index, however many the keys have.
    scans = 0;
    const values = Array.from({ length: 200 }, (_, k) => k * 13);
    const page = await core.execute("SELECT id, s FROM k WHERE v = ANY($1) LIMIT 5", [values]);
    if (!("batches" in page)) throw new Error("Expected rows");
    expect(oracleRows(page)).toHaveLength(5);
    expect(scans, "LIMIT 5").toBe(0);
  } finally {
    observeIndexReads(null);
    await core.close();
  }
});

it("takes as many parameters as PostgreSQL", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE p (id INT PRIMARY KEY, a INT, b TEXT)");
    const rows = 21_845;
    const values = Array.from({ length: rows }, (_, at) =>
      [1, 2, 3].map((k) => `$${String(at * 3 + k)}`).join(", "),
    );
    const parameters = Array.from({ length: rows }, (_, at) => [
      at,
      at % 7,
      `b${String(at)}`,
    ]).flat();
    expect(parameters).toHaveLength(65_535);
    await core.execute(`INSERT INTO p VALUES (${values.join("), (")})`, parameters);
    const list = Array.from({ length: 65_535 }, (_, at) => `$${String(at + 1)}`).join(", ");
    const found = await core.execute(
      `SELECT count(*) AS n, sum(a) AS a FROM p WHERE id IN (${list})`,
      Array.from({ length: 65_535 }, (_, at) => at * 2),
    );
    if (!("batches" in found)) throw new Error("Expected rows");
    let sum = 0;
    for (let id = 0; id < rows; id += 2) sum += id % 7;
    const [row] = oracleRows(found);
    expect([Number(row?.n), Number(row?.a)]).toEqual([Math.ceil(rows / 2), sum]);
    await expect(core.execute("SELECT $65536::int")).rejects.toThrow("65535 parameters");
  } finally {
    await core.close();
  }
}, 120_000);

it("a scan's time hardly depends on the length of the list", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE m (id INT PRIMARY KEY, s TEXT, d NUMERIC)");
    await core.execute(
      "INSERT INTO m SELECT g, 'text' || g, g + 0.5 FROM generate_series(1, 60000) g",
    );
    const timed = async (column: string, length: number): Promise<number> => {
      const item = (n: number) =>
        column === "s" ? quoted(`text${String(n * 3)}`) : `${String(n * 3)}.5`;
      const list = Array.from({ length }, (_, n) => item(n + 1)).join(", ");
      const sql = `SELECT count(id) AS n FROM m WHERE ${column} IN (${list})`;
      let best = Infinity;
      for (let run = 0; run < 4; run++) {
        const start = performance.now();
        const result = await core.execute(sql);
        best = Math.min(best, performance.now() - start);
        if (!("batches" in result)) throw new Error("Expected rows");
        expect(Number(oracleRows(result)[0]?.n)).toBe(length);
      }
      return best;
    };
    for (const where of ["memory", "groups"]) {
      for (const column of ["s", "d"]) {
        const short = await timed(column, 40);
        const long = await timed(column, 4000);
        expect(long / short, `${column} in ${where}`).toBeLessThan(60);
      }
      await core.harness.path.recycleLog();
    }
  } finally {
    await core.close();
  }
}, 120_000);
