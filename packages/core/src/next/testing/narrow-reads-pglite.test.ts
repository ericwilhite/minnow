/**
 * Index reads without the columns only their own condition used (lower/narrow-reads.ts), and
 * counts of index entries that read no row (exec/index-access.ts, exec/fast-point.ts).
 *
 * The law is PostgreSQL's rows: what a condition selects does not depend on which columns the
 * source reads, and a count is the number of visible rows whatever counted them.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { createReach, NARROW_READ_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { observeIndexReads } from "../exec/index-access.js";
import type { Rel } from "../ir/ir.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { checkPlan } from "./ir-check.js";
import { StorageCore } from "./storage-core.js";

type Source = Extract<Rel, { op: "keyLookup" | "indexRange" }>;

const counted: Array<{ entries: number; point: boolean }> = [];
let scans = 0;
beforeAll(() => {
  observeIndexReads({
    take: (rows) => rows,
    read: () => undefined,
    counted: (entries, point) => counted.push({ entries, point }),
    scanned: () => scans++,
  });
});
afterAll(() => {
  observeIndexReads(null);
});

function sources(value: unknown, into: Source[] = []): Source[] {
  if (Array.isArray(value)) for (const item of value) sources(item, into);
  else if (value !== null && typeof value === "object") {
    const { op } = value as { op?: unknown };
    if (op === "keyLookup" || op === "indexRange") into.push(value as Source);
    for (const item of Object.values(value)) sources(item, into);
  }
  return into;
}

describe("against PostgreSQL", () => {
  let pg: PGlite;
  let core: StorageCore;
  beforeAll(async () => {
    pg = new PGlite();
    await pg.waitReady;
  }, 60_000);
  afterEach(async () => {
    await core.close();
  });
  afterAll(async () => {
    await pg.close();
  });

  async function both(sql: string): Promise<void> {
    await pg.exec(sql);
    await core.execute(sql);
  }
  async function insert(rows: readonly string[]): Promise<void> {
    for (let at = 0; at < rows.length; at += 1000)
      await both(`INSERT INTO r VALUES ${rows.slice(at, at + 1000).join(", ")}`);
  }

  /** One value of `a` holds most rows, so that its count takes several steps. */
  async function load(rows: number, seed: number, stored: boolean): Promise<void> {
    await pg.exec("DROP TABLE IF EXISTS r");
    await both(
      "CREATE TABLE r (id INT PRIMARY KEY, a INT, b BIGINT NOT NULL, s TEXT, w NUMERIC NOT NULL)",
    );
    const row = fc.tuple(
      fc.oneof(
        { weight: 6, arbitrary: fc.constant("0") },
        { weight: 3, arbitrary: fc.integer({ min: 1, max: 60 }).map(String) },
        { weight: 1, arbitrary: fc.constant("NULL") },
      ),
      fc.integer({ min: 0, max: 30 }).map(String),
      fc.constantFrom("NULL", "''", "'x'", "'y'", "'yy'", "'é'"),
      fc.integer({ min: -9, max: 9 }).map((n) => `${String(n)}.5`),
    );
    const values = fc
      .sample(row, { seed, numRuns: rows })
      .map((cells, at) => `(${[String(at + 1), ...cells].join(", ")})`);
    const part = Math.ceil(rows / 3);
    await insert(values.slice(0, 2 * part));
    await both("CREATE INDEX r_a ON r (a)");
    await both("CREATE INDEX r_ba ON r (b, a)");
    if (stored) await core.harness.path.recycleLog();
    await both("CREATE INDEX r_b ON r (b)");
    await both("CREATE INDEX r_s ON r (s)");
    await insert(values.slice(2 * part));
    // Entries whose rows are gone, moved to another key, or moved with the same key.
    await both("DELETE FROM r WHERE id % 11 = 3");
    await both("UPDATE r SET a = 1 WHERE id % 13 = 5");
    await both("UPDATE r SET w = w + 1 WHERE id % 17 = 6");
    await both("UPDATE r SET a = NULL WHERE id % 97 = 7");
  }

  const statement = fc.record({
    keys: fc.constantFrom("a", "a", "b", "b, a", "s", "id"),
    condition: fc.constantFrom(
      ...([
        "one value",
        "one value",
        "values",
        "many values",
        "any of an array",
        "range",
        "null",
      ] as const),
      ...(["prefix and range", "prefix and range"] as const),
    ),
    values: fc.array(
      fc.oneof({ weight: 1, arbitrary: fc.constant(0) }, { weight: 3, arbitrary: fc.nat(62) }),
      { minLength: 3, maxLength: 3 },
    ),
    /** The comparisons of a range, with its first and its second value. */
    bounds: fc.constantFrom(
      ...([">= <", "> <=", ">= <=", "> <", ">=", ">", "<", "<="] as const).map((ops) =>
        ops.split(" "),
      ),
    ),
    beside: fc.constantFrom("none", "none", "none", "same column", "other column"),
    parameters: fc.boolean(),
    shape: fc.constantFrom(
      ...(["count", "count", "count", "beside another", "plus one", "constant"] as const),
      ...(["joined", "exists", "sum", "columns", "group"] as const),
    ),
  });

  it.each(
    seedsFor("next-narrow-reads", [0x0c01, 0x0c02]).flatMap((seed) => [
      { seed, stored: false },
      { seed, stored: true },
    ]),
  )(
    "gives PostgreSQL's rows (seed $seed, stored rows: $stored)",
    async ({ seed, stored }) => {
      const reach = createReach<string>("narrow index reads", NARROW_READ_REACH);
      core = await new StorageCore().open();
      await load(7000, seed, stored);
      await fc.assert(
        fc.asyncProperty(statement, async (q) => {
          reach.beginHistory();
          const texts = ["x", "y", "", "nothing", "é", "yy"];
          const parameters: Array<number | string> = [];
          const type = { a: "INT", b: "BIGINT", s: "TEXT", id: "INT" };
          const [lead, second] = q.keys.split(", ") as [keyof typeof type, "a" | undefined];
          const value = (at: number, column: keyof typeof type) => {
            // Past the three, on from the last in steps that come back to the same values.
            const n = q.values[at] ?? ((q.values[2] ?? 0) + (at % 23)) % 63;
            const cell = column === "s" ? (texts[n % texts.length] ?? "") : n;
            if (!q.parameters) return typeof cell === "string" ? `'${cell}'` : String(cell);
            parameters.push(cell);
            return `$${String(parameters.length)}::${type[column]}`;
          };
          const narrow = second ?? lead;
          const first = second === undefined ? "" : `${lead} = ${value(0, lead)} AND `;
          const [low, high] = [1, 2].sort((x, y) => (q.values[x] ?? 0) - (q.values[y] ?? 0));
          const range = (at: number) => value((at === 0 ? low : high) ?? 0, narrow);
          const where =
            q.condition === "null"
              ? `${first}${narrow} = NULL`
              : q.condition === "one value"
                ? `${first}${narrow} = ${value(1, narrow)}`
                : q.condition === "values"
                  ? `${first}${narrow} IN (${value(1, narrow)}, ${value(2, narrow)}, ${value(1, narrow)}${(q.values[0] ?? 0) % 2 === 0 ? ", NULL" : ""})`
                  : q.condition === "many values"
                    ? `${first}${narrow} IN (${Array.from({ length: 40 }, (_, at) => value(at + 1, narrow)).join(", ")})`
                    : q.condition === "any of an array"
                      ? `${first}${narrow} = ANY(ARRAY[${value(1, narrow)}, ${value(2, narrow)}, NULL])`
                      : `${first}${q.bounds.map((op, at) => `${narrow} ${op} ${range(at)}`).join(" AND ")}`;
          const beside =
            q.beside === "none"
              ? ""
              : q.beside === "same column"
                ? ` AND ${narrow}::text <> '7'`
                : " AND w > 0";
          const from = `FROM r WHERE ${where}${beside}`;
          const sql =
            q.shape === "count"
              ? `SELECT count(*) AS n ${from}`
              : q.shape === "beside another"
                ? `SELECT (SELECT count(*) ${from}) AS n, (SELECT count(*) FROM r WHERE a = 3) AS m`
                : q.shape === "plus one"
                  ? `SELECT count(*) + 1 AS n, count(*) FILTER (WHERE 1 = 1) AS m ${from}`
                  : q.shape === "constant"
                    ? `SELECT 1 AS one ${from}`
                    : q.shape === "joined"
                      ? `SELECT v.n, x.c FROM (SELECT count(*) AS c ${from}) x CROSS JOIN (VALUES (1), (2)) v(n) ORDER BY v.n`
                      : q.shape === "exists"
                        ? `SELECT EXISTS (SELECT 1 ${from}) AS e`
                        : q.shape === "sum"
                          ? `SELECT sum(w)::text AS w, count(s) AS n ${from}`
                          : q.shape === "columns"
                            ? `SELECT w::text AS w, id ${from} ORDER BY id`
                            : `SELECT ${narrow} AS k, count(*) AS n ${from} GROUP BY ${narrow} ORDER BY ${narrow} COLLATE "C"`.replace(
                                narrow === "s" ? "" : ' COLLATE "C"',
                                "",
                              );
          const lowered = core.lowerer.lower(sql, core.context());
          if (lowered.kind !== "query") throw new Error("Expected a query");
          checkPlan(lowered.plan, core.context().catalog);
          counted.length = 0;
          scans = 0;
          const result = await core.execute(sql, parameters);
          if (!("batches" in result)) throw new Error("Expected rows");
          const text = (rows: ReadonlyArray<Record<string, unknown>>) =>
            rows.map((row) =>
              Object.values(row).map((v) => (v === null ? null : String(v as number | string))),
            );
          const expected = (await pg.query<Record<string, unknown>>(sql, parameters)).rows;
          expect(text(oracleRows(result)), sql).toEqual(text(expected));

          const [source] = sources(lowered.plan);
          if (source === undefined) return;
          reach.reach(`index: ${q.keys}`);
          reach.reach(q.parameters ? "keys from parameters" : "keys from the statement");
          reach.reach(`condition: ${q.condition}`);
          reach.reach(`beside: ${q.beside}`);
          if (scans > 0 && q.condition !== "null") {
            reach.reach(`scanned: ${q.condition}`);
            if (q.condition.endsWith("range"))
              for (const op of q.bounds) reach.reach(`scanned: ${op}`);
          }
          if (source.columns.length > 0) {
            // A comparison with NULL stays a condition, and an array may be tested by a scan.
            const kept = q.condition === "null" || q.condition === "any of an array";
            if (q.shape === "sum" && q.beside === "none" && !kept) {
              expect(source.columns, sql).toHaveLength(2);
              reach.reach("read what is left of the columns");
            }
            return;
          }
          if (q.shape !== "count") {
            if (counted.some(({ point }) => !point)) reach.reach("counted as rows of no columns");
            return;
          }
          // Nothing but entries: the count and the entries counted agree.
          const total = Number(Object.values(expected[0] ?? {})[0]);
          expect(
            counted.reduce((sum, { entries }) => sum + entries, 0),
            sql,
          ).toBe(total);
          if (counted[0]?.point !== true) return;
          if (q.condition === "values") reach.reach("counted several values");
          reach.reach(
            total === 0
              ? "counted: none"
              : total <= 64
                ? "counted: at once"
                : total <= 2048
                  ? "counted: in a second read"
                  : "counted: in several steps",
          );
        }),
        { seed, numRuns: 400 },
      );
      reach.assertReached();
    },
    240_000,
  );
});

describe("a long count", () => {
  const ROWS = 30_000;
  let core: StorageCore;
  beforeAll(async () => {
    core = await new StorageCore().open();
    await core.execute("CREATE TABLE m (id INT PRIMARY KEY, chat INT NOT NULL, body TEXT)");
    await core.execute(
      `INSERT INTO m SELECT g, g % 2, repeat('x', 40) FROM generate_series(1, ${String(ROWS)}) g`,
    );
    await core.execute("CREATE INDEX m_chat ON m (chat)");
    await core.harness.path.recycleLog();
  }, 60_000);
  afterAll(async () => {
    await core.close();
  });
  const count = async (signal?: AbortSignal, governor?: Governor) => {
    const result = await core.execute(
      "SELECT count(*) AS n FROM m WHERE chat = $1",
      [1],
      signal,
      governor,
    );
    if (!("batches" in result)) throw new Error("Expected rows");
    return Number(oracleRows(result)[0]?.n);
  };

  it("counts entries in one pass, and gives its memory back", async () => {
    const governor = new Governor(64 << 20);
    counted.length = 0;
    for (let turn = 0; turn < 20; turn++) expect(await count(undefined, governor)).toBe(ROWS / 2);
    expect(counted).toEqual(Array.from({ length: 20 }, () => ({ entries: ROWS / 2, point: true })));
    expect(governor.usedBytes).toBe(0);
  });

  it("stops when cancelled, and gives its memory back", async () => {
    const governor = new Governor(64 << 20);
    let stopped = 0;
    for (let turn = 0; turn < 60; turn++) {
      const controller = new AbortController();
      const running = count(controller.signal, governor);
      for (let wait = 0; wait < turn; wait++) await Promise.resolve();
      controller.abort();
      await running.then(
        (found) => {
          expect(found).toBe(ROWS / 2);
        },
        () => stopped++,
      );
      expect(governor.usedBytes).toBe(0);
    }
    expect(stopped).toBeGreaterThan(0);
    expect(await count(undefined, governor)).toBe(ROWS / 2);
  });

  it("sees the rows of its own snapshot", async () => {
    const running = count();
    await core.execute("DELETE FROM m WHERE id <= 1000");
    expect(await running).toBe(ROWS / 2);
    expect(await count()).toBe(ROWS / 2 - 500);
  });
});
