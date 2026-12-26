/**
 * The type of a column of VALUES, against PostgreSQL (PGlite): every list of three rows over typed
 * and untyped constants, read by itself and in FROM.
 *
 * Law (PostgreSQL documentation, 10.5 "UNION, CASE, and Related Constructs"): the rows of VALUES
 * are typed together, so untyped constants take the type of any row that has one, wherever it is.
 * UNION types its members two at a time, so there two untyped constants are text.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = await PGlite.create();
  owner = await publicOwner({ capBytes: 64 << 20 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
}, 60_000);
afterAll(async () => {
  await db.close();
  await owner.close();
  await pg.close();
});

const POOL = ["NULL", "'7'", "'x'", "3", "2.5", "CAST(4 AS BIGINT)", "TRUE", "INTERVAL '1 day'"];
type List = readonly [string, string, string];
const LISTS: readonly List[] = POOL.flatMap((a) =>
  POOL.flatMap((b) => POOL.map((c) => [a, b, c] as const)),
);

type Answer = { readonly rows: unknown[][] } | { readonly state: string | undefined };
const native = (sql: string): Promise<Answer> =>
  db.execute(sql).then(
    (result) => ({ rows: result.tuples() }),
    (error: unknown) => ({ state: (error as { sqlState?: string }).sqlState }),
  );
const expected = (sql: string): Promise<Answer> =>
  pg.query<unknown[]>(sql, [], { rowMode: "array" }).then(
    ({ rows }) => ({ rows }),
    (error: unknown) => ({ state: (error as { code?: string }).code }),
  );

for (const [what, of] of [
  ["VALUES", ([a, b, c]: List) => `VALUES (1, ${a}), (2, ${b}), (3, ${c})`],
  ["UNION ALL", (list: List) => list.map((v) => `SELECT ${v} AS v`).join(" UNION ALL ")],
] as const)
  it(`types ${what} as PostgreSQL does`, async () => {
    const answers = { rows: 0, refused: 0 };
    for (const list of LISTS) {
      const sql = `SELECT CAST(v AS TEXT) FROM (${of(list)}) AS t${what === "VALUES" ? " (id, v)" : ""}`;
      const right = await expected(sql);
      expect(await native(sql), sql).toEqual(right);
      answers["rows" in right ? "rows" : "refused"]++;
    }
    expect(answers.rows).toBeGreaterThan(50);
    expect(answers.refused).toBeGreaterThan(50);
  }, 60_000);
