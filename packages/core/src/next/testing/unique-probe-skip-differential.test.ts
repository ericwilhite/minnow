/**
 * Updates that keep a unique key skip its probe (write/transaction.ts `#sameKeys`), against
 * PostgreSQL.
 *
 * Law (PostgreSQL, "Unique Constraints"): a statement that leaves two rows with one value of a
 * unique column fails with SQLSTATE 23505 and changes nothing. Minnow checks uniqueness when the
 * statement ends: each write step records the keys it gives a second live holder (suspects), and
 * the end verifies them. An update whose assigned columns are not a unique index's key columns
 * keeps that key and tombstones the old version in the same step, so the key keeps the holders it
 * had; it no longer probes the key. A duplicate it would have found was created by an earlier step
 * of the statement, which recorded it. The table here has a second unique key, `u`, beside the
 * primary key, and the statements are the ones that matter for the skip:
 * - an UPDATE of `v` only (skipped probes; must succeed with PostgreSQL's rows);
 * - an ON CONFLICT DO UPDATE of `v` beside a proposal that inserts an existing `u`, before or
 *   after it (the duplicate is recorded by the insert, the update skips its probe, the statement
 *   still fails with 23505);
 * - an UPDATE or ON CONFLICT DO UPDATE that assigns `u` on one row, onto another row's value or a
 *   fresh one (the probe runs: 23505 exactly when PostgreSQL raises it).
 * One row's key at a time: PostgreSQL checks each row when it is written and Minnow when the
 * statement ends, which differ for a statement that moves keys through each other (a known
 * divergence, not this change's).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, UNIQUE_PROBE_SKIP_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const MEMTABLE_ROWS = 16;
const SHAPES = [
  "update v",
  "upsert v after duplicate",
  "upsert v before duplicate",
  "upsert v",
  "update u",
  "upsert u",
] as const;
type Shape = (typeof SHAPES)[number];

/** The statement of `shape` over a table of `rows` rows (id k, u 10k, v k). */
function statement(shape: Shape, rows: number, a: number, b: number, collide: boolean): string {
  const id = (n: number) => 1 + (n % rows);
  const taken = 10 * id(b);
  const fresh = 100_000 + a;
  switch (shape) {
    case "update v":
      return `UPDATE t SET v = v + 1 WHERE id <= ${String(id(a))}`;
    case "upsert v after duplicate":
      return `INSERT INTO t VALUES (${String(5000 + a)}, ${String(taken)}, 0), (${String(id(a))}, 0, 0) ON CONFLICT (id) DO UPDATE SET v = t.v + 1`;
    case "upsert v before duplicate":
      return `INSERT INTO t VALUES (${String(id(a))}, 0, 0), (${String(5000 + a)}, ${String(taken)}, 0) ON CONFLICT (id) DO UPDATE SET v = t.v + 1`;
    case "upsert v":
      return `INSERT INTO t VALUES (${String(id(a))}, 0, 0), (${String(5000 + a)}, ${String(fresh)}, 0), (${String(id(b))}, 0, 0) ON CONFLICT (id) DO UPDATE SET v = t.v + EXCLUDED.v + 1`;
    case "update u":
      return `UPDATE t SET u = ${String(collide ? taken : fresh)} WHERE id = ${String(id(a))}`;
    case "upsert u":
      return `INSERT INTO t VALUES (${String(id(a))}, ${String(collide ? taken : fresh)}, 0) ON CONFLICT (id) DO UPDATE SET u = EXCLUDED.u`;
  }
}

it.each(seedsFor("next-unique-probe-skip", [0x23505, 0x23506]))(
  "keeps PostgreSQL's unique-key outcome when an update skips the probe of a key it keeps (seed %i)",
  async (seed) => {
    const reach = createReach("unique probe skip", UNIQUE_PROBE_SKIP_REACH);
    const pg = new PGlite();
    await pg.waitReady;
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom(...SHAPES),
          fc.integer({ min: 1, max: 40 }),
          fc.nat(),
          fc.nat(),
          fc.boolean(),
          async (shape, rows, a, b, collide) => {
            reach.beginHistory();
            const core = await new StorageCore(MEMTABLE_ROWS).open();
            try {
              const both = async (sql: string) => {
                await core.execute(sql);
                await pg.exec(sql);
              };
              await pg.exec("DROP TABLE IF EXISTS t");
              await both("CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER UNIQUE, v INTEGER)");
              await both(
                `INSERT INTO t VALUES ${Array.from({ length: rows }, (_, k) => `(${String(k + 1)}, ${String(10 * (k + 1))}, ${String(k + 1)})`).join(", ")}`,
              );
              if (rows > MEMTABLE_ROWS) reach.reach("rows past a memtable");
              const sql = statement(shape, rows, a, b, collide);
              const sqlState = async (
                run: () => Promise<unknown>,
                code: (e: unknown) => unknown,
              ) => {
                try {
                  await run();
                  return null;
                } catch (error) {
                  return code(error);
                }
              };
              const actual = await sqlState(
                () => core.execute(sql),
                (error) => (error as { sqlState?: string }).sqlState ?? String(error),
              );
              const expected = await sqlState(
                () => pg.query(sql),
                (error) => (error as { code?: string }).code ?? String(error),
              );
              expect(actual, sql).toEqual(expected);
              if (shape === "update v" || shape === "upsert v") reach.reach("key kept, accepted");
              if (shape.startsWith("upsert v ") && expected === "23505")
                reach.reach(
                  shape === "upsert v after duplicate"
                    ? "duplicate, then the key kept"
                    : "key kept, then the duplicate",
                );
              if ((shape === "update u" || shape === "upsert u") && expected === "23505")
                reach.reach("assigned key collides");
              if ((shape === "update u" || shape === "upsert u") && expected === null)
                reach.reach("assigned key accepted");
              const select = "SELECT id, u, v FROM t ORDER BY id";
              const table = await core.execute(select);
              if (!("batches" in table)) throw new Error("rows");
              expect(oracleRows(table), sql).toEqual((await pg.query(select)).rows);
              reach.reach("rows compared");
            } finally {
              await core.close();
            }
          },
        ),
        {
          seed,
          numRuns: 60,
          examples: [
            // The duplicate a skipped probe would have seen, recorded by the earlier insert.
            ["upsert v after duplicate", 3, 0, 1, false],
            ["upsert v before duplicate", 3, 0, 1, false],
            ["upsert v after duplicate", 20, 2, 18, false],
            ["update u", 3, 0, 1, true],
            ["upsert u", 3, 0, 1, true],
            ["update v", 20, 19, 0, false],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  },
  180_000,
);

/**
 * The other half of `#sameKeys`: an update that assigns none of a unique index's columns still
 * changes its key when the index covers a generated column the step regenerates. Here an FK action
 * moves a child's `pk`, which regenerates its unique `g`. A step that skipped that probe would
 * commit two children with one `g`. PostgreSQL's reference spells the parent-key follow as
 * `ON UPDATE CASCADE`; Minnow follows a referenced key's update without it.
 */
it("probes a unique generated key that an FK action regenerates", async () => {
  const pg = new PGlite();
  await pg.waitReady;
  const core = await new StorageCore(MEMTABLE_ROWS).open();
  try {
    const setup = [
      "CREATE TABLE p (id INTEGER PRIMARY KEY, k INTEGER UNIQUE, s TEXT)",
      "CREATE TABLE c (id INTEGER PRIMARY KEY, pk INTEGER REFERENCES p (k) ON UPDATE CASCADE, g INTEGER GENERATED ALWAYS AS (pk % 10) STORED UNIQUE)",
      "INSERT INTO p VALUES (1, 1, 'a'), (2, 12, 'b')",
      "INSERT INTO c (id, pk) VALUES (1, 1), (2, 12)",
    ];
    for (const sql of setup) {
      await core.execute(sql.replace(" ON UPDATE CASCADE", ""));
      await pg.exec(sql);
    }
    // Each moves child 1's pk from 1 to 22 or 32, regenerating g = 2 beside child 2's g = 2.
    for (const sql of [
      "INSERT INTO p VALUES (1, 0, 'x') ON CONFLICT (id) DO UPDATE SET k = 22",
      "UPDATE p SET k = 32 WHERE id = 1",
    ]) {
      const actual = await core.execute(sql).then(
        () => null,
        (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
      );
      const expected = await pg.query(sql).then(
        () => null,
        (error: unknown) => (error as { code?: string }).code ?? String(error),
      );
      expect(expected, sql).toBe("23505");
      expect(actual, sql).toBe(expected);
      const select = "SELECT id, pk, g FROM c ORDER BY id";
      const table = await core.execute(select);
      if (!("batches" in table)) throw new Error("rows");
      expect(oracleRows(table), sql).toEqual((await pg.query(select)).rows);
    }
  } finally {
    await core.close();
    await pg.close();
  }
}, 60_000);
