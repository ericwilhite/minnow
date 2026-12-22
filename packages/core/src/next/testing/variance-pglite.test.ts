/**
 * VAR_* and STDDEV_* against PostgreSQL (PGlite), the authority: float8_accum's running mean for
 * REAL and DOUBLE PRECISION, bit for bit, and numeric_stddev_internal's exact sums for the others,
 * with their display scale. Grouped, DISTINCT, FILTER, ROLLUP, beside a JSON aggregate, and as
 * window functions on both routes.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  createReach,
  INTEGER_AVG_WINDOW_FRAMES,
  VARIANCE_FLOATS,
  VARIANCE_REACH,
  VARIANCE_TYPES,
} from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { WindowOperator } from "../exec/window.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Type = (typeof VARIANCE_TYPES)[number];
type Floats = (typeof VARIANCE_FLOATS)[number];
type Answer = { rows: unknown[][] } | { error: unknown };

const FUNCTIONS = ["var_pop", "var_samp", "stddev_pop", "stddev_samp", "variance", "stddev"];
const calls = (argument: string, suffix = ""): string =>
  FUNCTIONS.map((fn) => `${fn}(${argument})${suffix} AS ${fn}`).join(", ");

const FRAMES: Record<(typeof INTEGER_AVG_WINDOW_FRAMES)[number], string> = {
  "whole partition": "PARTITION BY k",
  "running ROWS": "PARTITION BY k ORDER BY id ROWS UNBOUNDED PRECEDING",
  "running RANGE": "PARTITION BY k ORDER BY peer",
  "moving ROWS": "PARTITION BY k ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
  "moving RANGE": "PARTITION BY k ORDER BY peer RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
  "moving GROUPS":
    "PARTITION BY k ORDER BY peer GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES",
};

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = await PGlite.create();
  owner = await publicOwner({ planCacheBytes: 0 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
}, 60_000);
afterAll(async () => {
  await Promise.all([pg.close(), owner.close()]);
});

const code = (error: unknown): unknown => {
  const { sqlState, code } = error as { sqlState?: unknown; code?: unknown };
  return sqlState ?? code;
};
const answer = (rows: Promise<unknown[][]>): Promise<Answer> =>
  rows.then(
    (found) => ({ rows: found }),
    (error: unknown) => ({ error: code(error) }),
  );
const expected = (sql: string): Promise<Answer> =>
  answer(pg.query<unknown[]>(sql, [], { rowMode: "array" }).then((result) => result.rows));
const actual = (sql: string): Promise<Answer> =>
  answer(db.query(sql).then((result) => result.tuples() as unknown[][]));

/** The same rows, NUMERIC text with its scale and float bits included, or the same SQLSTATE. */
async function compare(sql: string): Promise<Answer> {
  const answers = await Promise.all([actual(sql), expected(sql)]);
  expect(answers[0], sql).toEqual(answers[1]);
  return answers[1];
}

function sample(type: Type, floats: Floats, random: () => number): string | null {
  const pick = (n: number): number => Math.floor(random() * n);
  const sign = random() < 0.5 ? "-" : "";
  if (random() < 0.15) return null;
  if (type === "smallint") return `${sign}${String(pick(32768))}`;
  if (type === "integer") return `${sign}${String(pick(2 ** 31))}`;
  if (type === "bigint")
    return `${sign}${String((BigInt(pick(2 ** 31)) << 32n) + BigInt(pick(9)))}`;
  if (type === "numeric") {
    if (random() < 0.05) return ["NaN", "Infinity", "-Infinity"][pick(3)] ?? null;
    return `${sign}${String(pick(1e6))}${"0".repeat(pick(3) * 9)}.${String(pick(1e6))}${"0".repeat(pick(4))}`;
  }
  const wide = type === "real" ? 1 : 10;
  switch (floats) {
    case "small":
      return String((pick(200) - 100) / 4);
    case "near a large offset":
      return String((type === "real" ? 2 ** 23 : 1e9) + pick(5));
    case "wide magnitudes":
      return `${sign}${String(random())}e${String((pick(21) - 10) * wide)}`;
    case "NaN and infinity":
      return random() < 0.3 ? (["NaN", "Infinity", "-Infinity"][pick(3)] ?? null) : String(pick(9));
    case "overflow":
      // The square leaves float8 (float4 has no value that large: its sums stay in range).
      return `${sign}${type === "real" ? "3e38" : "1e200"}`;
  }
}

/** Rows in (k, peer, id) order: a float state depends on its input order. */
function input(type: Type, floats: Floats, random: () => number): string {
  const sizes = [1, 2, 3 + Math.floor(random() * 6), 9, 2];
  let id = 0;
  const rows = sizes.flatMap((size, k) =>
    Array.from({ length: size }, (_, i) => {
      const x = k === 4 ? null : k === 0 ? "7" : sample(type, floats, random);
      return `(${String(id++)}, ${String(k)}, ${String(Math.floor(i / 2))}, ${x === null ? "NULL" : `'${x}'`}::${type})`;
    }),
  );
  return `(VALUES ${rows.join(", ")}) t(id, k, peer, x)`;
}

for (const seed of seedsFor("variance", [0xc12a, 0xc12b]))
  it(`matches PostgreSQL's variances, seed ${String(seed)}`, async () => {
    const reach = createReach("variance", VARIANCE_REACH);
    let streamRows = 1000;
    const actors = new Set<WindowOperator>();
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const push = WindowOperator.prototype.push;
    const spy = vi.spyOn(WindowOperator.prototype, "push").mockImplementation(function (
      this: WindowOperator,
      ...args
    ) {
      Object.assign(this.spec, { streamRows });
      actors.add(this);
      return push.apply(this, args);
    });
    try {
      await fc.assert(
        fc.asyncProperty(fc.integer(), async (rowSeed) => {
          reach.beginHistory();
          const random = mulberry32(rowSeed);
          for (const type of VARIANCE_TYPES) {
            const float = type === "real" || type === "double precision";
            for (const floats of float ? VARIANCE_FLOATS : (["small"] as const)) {
              const from = input(type, floats, random);
              const grouped = await compare(
                `SELECT k, ${calls("x")}, avg(x) AS a, count(x) AS n FROM ${from} GROUP BY k ORDER BY k`,
              );
              reach.reach(`grouped ${type}`);
              if (float) reach.reach(`grouped ${floats}`);
              if ("error" in grouped) {
                expect(grouped.error).toBe("22003");
                reach.reach("22003");
              } else {
                expect(grouped.rows[0]?.slice(1, 5)).toEqual(
                  float ? [0, null, 0, null] : ["0", null, "0", null],
                );
                reach.reach("NULL for one value");
              }
              await compare(
                `SELECT k, ${calls("x", " FILTER (WHERE peer <> 1)")} FROM ${from} GROUP BY k ORDER BY k`,
              );
              reach.reach(`filter ${type}`);
              await compare(`SELECT k, ${calls("x")} FROM ${from} GROUP BY ROLLUP(k) ORDER BY k`);
              reach.reach(`rollup ${type}`);
              await compare(
                `SELECT json_agg(id ORDER BY id)::text AS j, ${calls("x")} FROM ${from}`,
              );
              reach.reach(`beside JSON ${type}`);
              // PostgreSQL sorts a DISTINCT argument, so a float's last bits follow that order.
              const distinct = `SELECT k, ${calls("DISTINCT x")} FROM ${from} GROUP BY k ORDER BY k`;
              if (!float) await compare(distinct);
              else if (floats === "small") {
                const answers = await Promise.all([actual(distinct), expected(distinct)]);
                const rounded = answers.map((found) =>
                  "rows" in found
                    ? found.rows.map((row) =>
                        row.map((x) => (x === null ? null : Number(x).toPrecision(12))),
                      )
                    : found,
                );
                expect(rounded[0], distinct).toEqual(rounded[1]);
              }
              reach.reach(`distinct ${type}`);
              for (const route of ["resident", "streamed"] as const) {
                streamRows = route === "streamed" ? 1 : 1000;
                for (const frame of INTEGER_AVG_WINDOW_FRAMES) {
                  actors.clear();
                  const found = await compare(
                    `SELECT id, ${calls("x", ` OVER (${FRAMES[frame]})`)} FROM ${from} ORDER BY id`,
                  );
                  expect(actors.size).toBeGreaterThan(0);
                  if ("rows" in found)
                    for (const actor of actors) {
                      const { streamedPartitions, partitions } = actor.profile;
                      expect(partitions).toBeGreaterThan(0);
                      // The one-row partition is never above the threshold.
                      expect(streamedPartitions).toBe(route === "streamed" ? partitions - 1 : 0);
                    }
                  reach.reach(`${route} ${type} ${frame}`);
                  if (float) reach.reach(`${route} ${floats}`);
                }
              }
            }
          }
        }),
        { seed, numRuns: 5, endOnFailure: true },
      );
      reach.assertReached();
    } finally {
      spy.mockRestore();
    }
  }, 120_000);

it("names, types, expressions and subqueries follow PostgreSQL", async () => {
  for (const sql of [
    "CREATE TABLE v(id INT PRIMARY KEY, i INT, f DOUBLE PRECISION, r REAL)",
    "INSERT INTO v VALUES (1, 1, 1000000001, 1.5), (2, 3, 1000000002, 3), (3, 3, 1000000003, NULL)",
  ]) {
    await pg.exec(sql);
    await db.execute(sql);
  }
  for (const sql of [
    "SELECT variance(i), stddev(i), var_pop(f), stddev_samp(r) FROM v",
    "SELECT var_pop(ALL i) AS a, sqrt(var_pop(f)) AS b, var_samp(f) + 1 AS c FROM v",
    "SELECT i, var_pop(f) AS a FROM v GROUP BY i HAVING var_pop(f) > 0 ORDER BY stddev(f)",
    "SELECT var_pop(i) AS a, stddev_pop(DISTINCT i) AS b FROM v WHERE false",
    "SELECT id, id IN (SELECT var_samp(f) FROM v) AS a FROM v ORDER BY id",
    "SELECT id, id IN (SELECT mode() WITHIN GROUP (ORDER BY i) FROM v) AS a FROM v ORDER BY id",
    "SELECT variance(NULL) AS a, stddev_pop('2.5') AS b",
  ]) {
    const [native, postgres] = await Promise.all([
      db.query(sql),
      pg.query<unknown[]>(sql, [], { rowMode: "array" }),
    ]);
    expect(native.tuples(), sql).toEqual(postgres.rows);
    expect(
      native.columns.map(({ name }) => name),
      sql,
    ).toEqual(postgres.fields.map(({ name }) => name));
  }
  for (const sql of ["SELECT variance('a'::text)", "SELECT variance(i, i) FROM v"])
    expect(await actual(sql), sql).toEqual(await expected(sql));
});
