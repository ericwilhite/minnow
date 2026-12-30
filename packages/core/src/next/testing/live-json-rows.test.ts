/**
 * Live queries whose rows hold JSON arrays that a run writes straight into its result.
 *
 * Law (site docs, live queries): a live query shows the rows of the same query run once. The
 * admission of a run has room for each of its rows (`exec/result-sink.ts`, `allocateOwnedResult`),
 * whatever went out before, and however much larger a late row is.
 */
import { expect, it } from "vitest";
import { until } from "../async.test-support.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const COLUMNS = Array.from({ length: 10 }, (_, at) => `c${String(at)}`);
const array = (fields: string, from: string) =>
  `COALESCE((SELECT JSON_ARRAYAGG(JSON_OBJECT(${fields})) FROM (${from}) AS x), JSON_ARRAY())`;
const CHILDREN = array(
  ["a", "b", "c", "d"].map((name) => `'${name}_with_a_long_name' VALUE x.${name}`).join(", "),
  "SELECT id, a, b, c, d FROM child WHERE child.parent_id = p.id ORDER BY child.id",
);
const GRANDCHILDREN = array(
  "'child_id_long_name' VALUE x.child_id, 't_with_a_long_name' VALUE x.t",
  "SELECT leaf.child_id, leaf.t FROM leaf JOIN child ON child.id = leaf.child_id WHERE child.parent_id = p.id",
);

interface Row extends Record<string, unknown> {
  readonly id: number;
  readonly two: string;
}
/** The query leaves the order of its rows open, and that of the grandchildren in each. */
const inOrder = (rows: readonly Row[]) =>
  rows
    .map((row) => ({
      ...row,
      two: (JSON.parse(row.two) as unknown[]).map((one) => JSON.stringify(one)).sort(),
    }))
    .sort((a, b) => a.id - b.id);

for (const capMib of [32, 128, 512])
  for (const rows of [111, 2_000])
    it(`rows with JSON arrays load, ${String(rows)} of them at ${String(capMib)} MiB`, async () => {
      const owner = await publicOwner({ capBytes: capMib << 20 });
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      try {
        await db.execute(
          `CREATE TABLE parent (id INTEGER PRIMARY KEY, ${COLUMNS.map((name, at) => `${name} ${at % 2 === 1 ? "TEXT" : "INTEGER"}`).join(", ")})`,
        );
        await db.execute(
          "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER, a INTEGER, b INTEGER, c INTEGER, d INTEGER)",
        );
        await db.execute("CREATE TABLE leaf (id INTEGER PRIMARY KEY, child_id INTEGER, t TEXT)");
        await db.execute(
          `INSERT INTO parent SELECT i, ${COLUMNS.map((_, at) => (at % 2 === 1 ? `'text ' || (i * ${String(at + 7)}) % 1000` : `(i * ${String(at + 3)}) % 1000`)).join(", ")}
            FROM generate_series(0, ${String(rows - 1)}) g(i)`,
        );
        // The last rows have ten times the children of the others.
        await db.execute(
          `INSERT INTO child SELECT i * 10 + k, i, i % 1000, k * 77, (i * k) % 1000, 7
            FROM generate_series(0, ${String(rows - 1)}) g(i) CROSS JOIN generate_series(0, 9) s(k)
            WHERE k = 0 OR i >= ${String(Math.floor(rows * 0.95))}`,
        );
        await db.execute(
          "INSERT INTO leaf SELECT id * 2 + k, id, (id % 1000)::text FROM child CROSS JOIN generate_series(0, 1) s(k)",
        );
        for (const columns of [0, 5, 10]) {
          const names = ["id", ...COLUMNS.slice(0, columns)].map((name) => `p.${name}`);
          const sql = `SELECT ${names.join(", ")}, ${CHILDREN} AS one, ${GRANDCHILDREN} AS two FROM parent p`;
          const once = inOrder((await db.query<Row>(sql)).rows());
          expect(once).toHaveLength(rows);
          const store = db.liveQuery<Row>(sql);
          store.subscribe(() => undefined);
          await until(() => store.getSnapshot().status !== "loading", 20_000);
          const now = store.getSnapshot();
          expect(now.status, now.status === "error" ? String(now.error) : "").toBe("ready");
          expect(inOrder(now.rows)).toEqual(once);
          await store.close();
        }
      } finally {
        await db.close();
        await owner.close();
      }
    }, 60_000);
