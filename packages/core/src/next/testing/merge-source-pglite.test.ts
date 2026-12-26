/** MERGE ... USING source AS s(a, b) against PostgreSQL (PGlite): every kind of source, with its
 * columns renamed by the alias and not, and what each WHEN branch then writes. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, MERGE_SOURCE_REACH, MERGE_SOURCES } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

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

/** The SQLSTATE, or null for a statement that ran. */
async function run(sql: string): Promise<unknown> {
  const states = await Promise.all(
    [db.execute(sql), pg.query(sql)].map((statement: Promise<unknown>) =>
      statement.then(
        () => null,
        (error: unknown) => {
          const { sqlState, code } = error as { sqlState?: unknown; code?: unknown };
          return sqlState ?? code;
        },
      ),
    ),
  );
  expect(states[0], sql).toBe(states[1]);
  return states[1];
}

async function target(sql: string): Promise<unknown[][]> {
  const read = "SELECT id, x, note FROM target ORDER BY id";
  const native = (await db.query(read)).tuples();
  const { rows } = await pg.query<unknown[]>(read, [], { rowMode: "array" });
  expect(native, sql).toEqual(rows);
  return rows;
}

for (const seed of seedsFor("merge-source", [0x3e6e, 0x3e6f]))
  it(`writes what PostgreSQL writes, seed ${String(seed)}`, async () => {
    const reach = createReach("MERGE sources", MERGE_SOURCE_REACH);
    await fc.assert(
      fc.asyncProperty(fc.integer(), async (rowSeed) => {
        reach.beginHistory();
        const random = mulberry32(rowSeed);
        const pick = (n: number): number => Math.floor(random() * n);
        const rows = (n: number, from: () => number): string =>
          Array.from({ length: n }, () => `(${String(from())}, ${String(pick(100))})`).join(", ");
        for (const source of MERGE_SOURCES)
          for (const columns of ["named", "renamed"] as const) {
            await run("DROP VIEW IF EXISTS source_view");
            await run("DROP TABLE IF EXISTS source");
            await run("DROP TABLE IF EXISTS target");
            await run("CREATE TABLE target(id INT PRIMARY KEY, x INT, note TEXT)");
            await run("CREATE TABLE source(k INT, v INT)");
            await run("CREATE VIEW source_view AS SELECT k, v + 1 AS v FROM source");
            await run(
              "INSERT INTO target VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c'), (4, 4, 'd')",
            );
            // Mostly distinct keys; a repeated one that matches is a cardinality violation.
            const keys = [1, 2, 3, 4, 5, 6, 7, 8].sort(() => random() - 0.5);
            const list = rows(4, () => (random() < 0.05 ? 1 : (keys.pop() ?? 9)));
            await run(`INSERT INTO source VALUES ${list}`);
            const from = {
              VALUES: `(VALUES ${list})`,
              query: "(SELECT k, v * 2 AS v FROM source WHERE k > 0)",
              table: "source",
              view: "source_view",
            }[source];
            const [k, v] =
              columns === "renamed"
                ? (["a", '"Total"'] as const)
                : source === "VALUES"
                  ? (["column1", "column2"] as const)
                  : (["k", "v"] as const);
            const using = `${from} ${pick(2) === 0 ? "AS " : ""}s${columns === "renamed" ? `(${k}, ${v})` : ""}`;
            const matched = [`UPDATE SET x = s.${v} + t.x, note = 'seen'`, "DELETE", "DO NOTHING"][
              pick(3)
            ];
            const sql =
              `MERGE INTO target AS t USING ${using} ON t.id = s.${k} ` +
              `WHEN MATCHED AND s.${v} > ${String(pick(100))} THEN ${matched ?? "DELETE"} ` +
              `WHEN MATCHED THEN UPDATE SET note = 'rest' ` +
              `WHEN NOT MATCHED AND s.${k} <> 6 THEN INSERT (id, x) VALUES (s.${k}, s.${v}) ` +
              `WHEN NOT MATCHED THEN DO NOTHING`;
            const state = await run(sql);
            const after = await target(sql);
            reach.reach(`${source}, ${columns}`);
            if (state !== null) {
              expect(state).toBe("21000");
              reach.reach("21000");
              continue;
            }
            if (after.some(([, , note]) => note === "seen")) reach.reach("update");
            if (after.filter(([id]) => Number(id) <= 4).length < 4) reach.reach("delete");
            if (after.some(([id]) => Number(id) > 4)) reach.reach("insert");
            if (list.includes("(6,")) reach.reach("nothing");
          }
      }),
      { seed, numRuns: 8, endOnFailure: true },
    );
    reach.assertReached();
  }, 120_000);

it("refuses a column list that is too long", async () => {
  const sql =
    "MERGE INTO target USING (VALUES (1, 2)) AS s(a, b, c) ON target.id = s.a WHEN MATCHED THEN DELETE";
  const message = 'table "s" has 2 columns available but 3 columns specified';
  await expect(pg.query(sql)).rejects.toMatchObject({ code: "42P10", message });
  await expect(db.execute(sql)).rejects.toMatchObject({ sqlState: "42P10", message });
});

it("INSERT VALUES without a column list fills the first columns", async () => {
  await run("DROP VIEW IF EXISTS source_view");
  await run("DROP TABLE IF EXISTS target");
  await run("CREATE TABLE target(id INT PRIMARY KEY, x INT, note TEXT DEFAULT 'new')");
  for (const insert of [
    "INSERT VALUES (a)",
    "INSERT VALUES (a + 10, b)",
    "INSERT VALUES (a + 20, b, 'c')",
    "INSERT VALUES (a + 30, b, 'c', 4)",
    "INSERT (id) VALUES (a + 40, b)",
    "INSERT (id, x) VALUES (a + 50)",
  ]) {
    const sql = `MERGE INTO target USING (VALUES (1, 2), (2, 3)) AS s(a, b) ON false WHEN NOT MATCHED THEN ${insert}`;
    await run(sql);
    await target(sql);
  }
});
