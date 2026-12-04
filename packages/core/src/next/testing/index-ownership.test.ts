/**
 * A UNIQUE or PRIMARY KEY constraint owns its index: `DROP INDEX` of it fails with 2BP01 and
 * the constraint stays, while a user's `CREATE UNIQUE INDEX` drops like any index (PostgreSQL's
 * dependency.c; UNIQUE_CONSTRAINT_INDEX_DROPPED). The owner must survive an ALTER and a reopen.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, INDEX_OWNERSHIP_REACH } from "../../testing/reach.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";

interface Outcome {
  readonly state: string | null;
  readonly message: string | null;
}
const outcome = async (work: () => unknown): Promise<Outcome> => {
  try {
    await work();
    return { state: null, message: null };
  } catch (e) {
    if (e && typeof e === "object") {
      const message = "message" in e && typeof e.message === "string" ? e.message : null;
      if ("sqlState" in e && typeof e.sqlState === "string") return { state: e.sqlState, message };
      if ("code" in e && typeof e.code === "string") return { state: e.code, message };
    }
    throw e;
  }
};

for (const seed of seedsFor("next-index-ownership", [0x0b1d, 0x0b1e]))
  it(`keeps a constraint's index until the constraint goes, seed ${String(seed)}`, async () => {
    const pg = new PGlite(),
      reach = createReach("index ownership", INDEX_OWNERSHIP_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            constraint: fc.boolean(),
            pk: fc.boolean(),
            fk: fc.boolean(),
            width: fc.constantFrom(1, 2),
            named: fc.boolean(),
            alter: fc.boolean(),
            reopenBefore: fc.boolean(),
            dropPrimary: fc.boolean(),
            checkpoint: fc.boolean(),
          }),
          async (h) => {
            reach.beginHistory();
            // Without a primary key the front end turns a table's first one-column UNIQUE into
            // its key (UNIQUE_PROMOTED_TO_PRIMARY_KEY), so that shape is drawn with two columns.
            const width = h.constraint && !h.pk ? 2 : h.width;
            const named = h.named || width === 2;
            const keyColumns = width === 1 ? "x" : "x, w";
            const key = !h.constraint ? "tu" : named ? "tk" : "t_x_key";
            const dropPrimary = h.pk && h.dropPrimary;
            const core = await new StorageCore().open();
            // PostgreSQL's text is compared for DROP INDEX, the statement under test.
            const both = async (sql: string, text = false) => {
              const authority = await outcome(() => pg.exec(sql));
              const engine = await outcome(() => core.execute(sql));
              expect(engine.state, sql).toBe(authority.state);
              if (text) expect(engine.message, sql).toBe(authority.message);
              return authority.state;
            };
            const same = async () => {
              const rows = "SELECT id, x, w FROM t ORDER BY id, x, w";
              const result = await core.execute(rows);
              if (!("batches" in result)) throw new Error("expected rows");
              expect(oracleRows(result)).toEqual((await pg.query(rows)).rows);
              const indexes = core.harness.path.catalog
                .tableByName("t")
                ?.indexes.filter((index) => index.role !== "foreignKey")
                .map((index) => index.name)
                .sort();
              const authority = await pg.query<{ indexname: string }>(
                "SELECT indexname FROM pg_indexes WHERE tablename = 't' ORDER BY 1",
              );
              expect(indexes).toEqual(authority.rows.map((row) => row.indexname).sort());
            };
            try {
              const column = `x INT${h.constraint && !named ? " UNIQUE" : ""}${h.fk ? " REFERENCES p (a)" : ""}`;
              for (const sql of [
                ...(h.fk
                  ? ["CREATE TABLE p (a INT PRIMARY KEY)", "INSERT INTO p VALUES (1), (2)"]
                  : []),
                `CREATE TABLE t (id INT${h.pk ? " PRIMARY KEY" : ""}, ${column}, w INT${
                  h.constraint && named ? `, CONSTRAINT tk UNIQUE (${keyColumns})` : ""
                })`,
                ...(h.constraint ? [] : [`CREATE UNIQUE INDEX tu ON t (${keyColumns})`]),
                "INSERT INTO t (id, x, w) VALUES (1, 1, 1), (2, 2, 1), (3, NULL, 2), (4, NULL, 2)",
                ...(h.alter ? ["ALTER TABLE t ADD COLUMN z INT"] : []),
              ])
                expect(await both(sql), sql).toBeNull();
              if (h.reopenBefore) {
                await core.reopen();
                reach.reach("reopened before DROP INDEX");
              }
              reach.reach(h.constraint ? "UNIQUE constraint's index" : "user unique index");
              reach.reach(h.pk ? "with a primary key" : "without a primary key");
              reach.reach(h.fk ? "foreign key on its column" : "no foreign key");
              reach.reach(width === 1 ? "one column" : "two columns");
              if (h.constraint) reach.reach(named ? "named constraint" : "column UNIQUE");
              if (h.alter) reach.reach("after ALTER");

              const dropped = await both(`DROP INDEX ${dropPrimary ? "t_pkey" : key}`, true);
              if (dropPrimary) {
                expect(dropped).toBe("2BP01");
                reach.reach("primary key's index refused");
                expect(await both("INSERT INTO t (id, x, w) VALUES (1, 9, 9)")).toBe("23505");
              } else if (h.constraint) {
                expect(dropped).toBe("2BP01");
                reach.reach("constraint's index refused");
              } else {
                expect(dropped).toBeNull();
                reach.reach("user index dropped");
              }
              const duplicate = await both("INSERT INTO t (id, x, w) VALUES (9, 1, 1)");
              reach.reach(duplicate === null ? "duplicate stored" : "duplicate refused");
              await same();
              if (h.checkpoint) await core.harness.path.recycleLog();
              reach.reach(h.checkpoint ? "checkpoint" : "WAL");
              await core.reopen();
              await same();
              expect(await both("INSERT INTO t (id, x, w) VALUES (10, 1, 1)")).toBe(duplicate);
              expect(await both("INSERT INTO t (id, x, w) VALUES (11, NULL, 2)")).toBeNull();
              await same();
            } finally {
              await core.close();
              await pg.exec("DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS p");
            }
          },
        ),
        { seed, numRuns: 64 },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 180_000);
