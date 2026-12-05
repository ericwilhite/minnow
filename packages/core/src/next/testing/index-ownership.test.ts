/**
 * A UNIQUE or PRIMARY KEY constraint owns its index: `DROP INDEX` of it fails with 2BP01 and
 * the constraint stays, while a user's `CREATE UNIQUE INDEX` drops like any index (PostgreSQL's
 * dependency.c; UNIQUE_CONSTRAINT_INDEX_DROPPED). The owner must survive an ALTER and a reopen.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, INDEX_OWNERSHIP_REACH } from "../../testing/reach.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import { Catalog, type LoggedChange } from "../write/catalog.js";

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

/**
 * Only a table's definition makes a constraint's index (PostgreSQL: CREATE INDEX never makes a
 * constraint; IndexDef.role). A direct createIndex that claims an owned role is refused: else the
 * next ALTER passes a "unique" one back as a UNIQUE constraint and marks it unique over the
 * duplicates it holds, which DROP INDEX then cannot remove, and drops a stray "primary" one.
 */
it("refuses a direct index that claims a constraint's role", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE t (id INT PRIMARY KEY, w INT)");
    await core.execute("INSERT INTO t VALUES (1, 5), (2, 5)");
    const t = core.harness.path.catalog.tableByName("t");
    if (t === undefined) throw new Error("no t");
    const column = (name: string) => t.columns.find((c) => c.name === name)?.id ?? -1;
    for (const [role, unique] of [
      ["unique", false],
      ["unique", true],
      ["primary", false],
      ["foreignKey", false],
    ] as const) {
      // w holds a duplicate, so the unique request takes id, whose rows a unique build accepts.
      const columnIds = [column(unique ? "id" : "w")];
      const index = { name: `i_${role}_${String(unique)}`, tableId: t.id, columnIds, unique, role };
      const minted = await outcome(() => core.change({ kind: "createIndex", index }));
      expect(minted.state, `${role}, unique ${String(unique)}`).toBe("MINNOW_CATALOG_CHANGE");
    }
  } finally {
    await core.close();
  }
});

/**
 * Replay applies a logged drop of a constraint's index: the refusal is the live request's
 * (`Catalog.change`), and a writer may log such a drop (#111's DROP COLUMN does, from an ALTER's
 * plan), so the log must reopen with the index gone and the rows it no longer guards kept. The log
 * is made as that writer makes it: the catalog logs the drop without the request's check.
 */
it("replays a logged drop of a constraint's index from the WAL", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE t (id INT PRIMARY KEY, x INT UNIQUE)");
    await core.execute("INSERT INTO t VALUES (1, 1)");
    const table = core.harness.path.catalog.tableByName("t");
    const index = table?.indexes.find((candidate) => candidate.name === "t_x_key");
    if (table === undefined || index === undefined) throw new Error("no t_x_key");
    expect(index.role).toBe("unique");
    // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (call)
    const change = Catalog.prototype.change;
    const writer = vi.spyOn(Catalog.prototype, "change").mockImplementation(function (
      this: Catalog,
      request,
      version,
    ) {
      if (request.kind !== "dropIndex") return change.call(this, request, version);
      const entry = {
        op: "dropIndex",
        tableId: table.id,
        indexId: request.indexId,
        expectedVersion: this.version,
        version,
      } as LoggedChange;
      return { catalog: this.apply(entry, version), logged: [entry], id: null };
    });
    let logged: Outcome;
    try {
      logged = await outcome(() =>
        core.write((statement) =>
          statement.changeCatalog({ kind: "dropIndex", indexId: index.id }),
        ),
      );
    } finally {
      writer.mockRestore();
    }
    expect(logged, "the writer logs the drop").toEqual({ state: null, message: null });
    const path = core.harness.path;
    const dropLsn = path.appliedLsn;
    await core.execute("INSERT INTO t VALUES (2, 1)");
    // The drop is in the WAL, not a checkpoint: the reopen replays it.
    expect(path.state().root.globalLsn, "no checkpoint covers the drop").toBeLessThan(dropLsn);
    const reopened = await outcome(() => core.reopen());
    expect(reopened, "the reopen replays the logged drop").toEqual({ state: null, message: null });
    expect(
      core.harness.path.catalog.tableByName("t")?.indexes.map((candidate) => candidate.name),
    ).toEqual(["t_pkey"]);
    await core.execute("INSERT INTO t VALUES (3, 1)");
    const rows = await core.execute("SELECT id, x FROM t ORDER BY id");
    if (!("batches" in rows)) throw new Error("expected rows");
    expect(oracleRows(rows)).toEqual([
      { id: 1, x: 1 },
      { id: 2, x: 1 },
      { id: 3, x: 1 },
    ]);
  } finally {
    await core.close();
  }
});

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
            before: fc.constantFrom("none" as const, "reopen" as const, "checkpoint" as const),
            // Quoted names: spaced (quoted for their characters) or reserved words (for the word).
            names: fc.constantFrom("plain" as const, "spaced" as const, "keyword" as const),
            dropPrimary: fc.boolean(),
            ifExists: fc.boolean(),
            checkpoint: fc.boolean(),
          }),
          async (h) => {
            reach.beginHistory();
            // Without a primary key the front end turns a table's first one-column UNIQUE into
            // its key (UNIQUE_PROMOTED_TO_PRIMARY_KEY), so that shape is drawn with two columns.
            const width = h.constraint && !h.pk ? 2 : h.width;
            const named = h.named || width === 2;
            const keyColumns = width === 1 ? "x" : "x, w";
            // Quoted names: PostgreSQL's message quotes the index and the table, not the constraint.
            const quoted = h.names !== "plain";
            const [table, constraintName, userIndex] =
              h.names === "spaced"
                ? ["T Space", "U Q", "U I"]
                : h.names === "keyword"
                  ? ["order", "select", "user"]
                  : ["t", "tk", "tu"];
            const q = (name: string) => (quoted ? `"${name}"` : name);
            const t = q(table);
            const key = !h.constraint ? userIndex : named ? constraintName : `${table}_x_key`;
            const dropPrimary = h.pk && h.dropPrimary;
            const target = dropPrimary ? `${table}_pkey` : key;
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
              const rows = `SELECT id, x, w FROM ${t} ORDER BY id, x, w`;
              const result = await core.execute(rows);
              if (!("batches" in result)) throw new Error("expected rows");
              expect(oracleRows(result)).toEqual((await pg.query(rows)).rows);
              const indexes = core.harness.path.catalog
                .tableByName(table)
                ?.indexes.filter((index) => index.role !== "foreignKey")
                .map((index) => index.name)
                .sort();
              const authority = await pg.query<{ indexname: string }>(
                "SELECT indexname FROM pg_indexes WHERE tablename = $1 ORDER BY 1",
                [table],
              );
              expect(indexes).toEqual(authority.rows.map((row) => row.indexname).sort());
            };
            try {
              const column = `x INT${h.constraint && !named ? " UNIQUE" : ""}${h.fk ? " REFERENCES p (a)" : ""}`;
              for (const sql of [
                ...(h.fk
                  ? ["CREATE TABLE p (a INT PRIMARY KEY)", "INSERT INTO p VALUES (1), (2)"]
                  : []),
                `CREATE TABLE ${t} (id INT${h.pk ? " PRIMARY KEY" : ""}, ${column}, w INT${
                  h.constraint && named
                    ? `, CONSTRAINT ${q(constraintName)} UNIQUE (${keyColumns})`
                    : ""
                })`,
                ...(h.constraint ? [] : [`CREATE UNIQUE INDEX ${q(key)} ON ${t} (${keyColumns})`]),
                `INSERT INTO ${t} (id, x, w) VALUES (1, 1, 1), (2, 2, 1), (3, NULL, 2), (4, NULL, 2)`,
                ...(h.alter ? [`ALTER TABLE ${t} ADD COLUMN z INT`] : []),
              ])
                expect(await both(sql), sql).toBeNull();
              if (h.before === "checkpoint") {
                // A recycle can resolve without publishing (write/engine.ts), so check that the
                // checkpoint the reopen loads holds the catalog: the roles are read back from it.
                const path = core.harness.path;
                const recycles = path.maintenance.recycles;
                await path.quiesce();
                await path.recycleLog();
                expect(path.maintenance.recycles, "the checkpoint published").toBeGreaterThan(
                  recycles,
                );
                expect(path.state().root.globalLsn, "the checkpoint covers the log").toBe(
                  path.appliedLsn,
                );
              }
              if (h.before !== "none") {
                await core.reopen();
                reach.reach(
                  h.before === "checkpoint"
                    ? "checkpointed before DROP INDEX"
                    : "reopened before DROP INDEX",
                );
              }
              if (quoted) reach.reach("quoted names");
              reach.reach(h.constraint ? "UNIQUE constraint's index" : "user unique index");
              reach.reach(h.pk ? "with a primary key" : "without a primary key");
              reach.reach(h.fk ? "foreign key on its column" : "no foreign key");
              reach.reach(width === 1 ? "one column" : "two columns");
              if (h.constraint) reach.reach(named ? "named constraint" : "column UNIQUE");
              if (h.alter) reach.reach("after ALTER");

              const owned = dropPrimary || h.constraint;
              if (owned) {
                // The write path's own catalog refuses the same drop (Statement.changeCatalog).
                const indexId = core.harness.path.catalog
                  .tableByName(table)
                  ?.indexes.find((index) => index.name === target)?.id;
                if (indexId === undefined) throw new Error(`no index ${target}`);
                const direct = await outcome(() =>
                  core.write((statement) =>
                    statement.changeCatalog({ kind: "dropIndex", indexId }),
                  ),
                );
                expect(direct.state, "a direct catalog drop").toBe("2BP01");
                reach.reach("direct catalog drop refused");
              }
              // IF EXISTS forgives only a missing index (PostgreSQL); an owned one still refuses.
              const ifExists = h.ifExists ? "IF EXISTS " : "";
              const dropped = await both(`DROP INDEX ${ifExists}${q(target)}`, true);
              if (h.ifExists) reach.reach(owned ? "IF EXISTS refused" : "IF EXISTS dropped");
              if (h.names === "keyword" && dropped === "2BP01")
                reach.reach("reserved-word names in a refusal");
              if (h.before === "checkpoint")
                reach.reach("drop decided after a checkpointed reopen");
              if (dropPrimary) {
                expect(dropped).toBe("2BP01");
                reach.reach("primary key's index refused");
                expect(await both(`INSERT INTO ${t} (id, x, w) VALUES (1, 9, 9)`)).toBe("23505");
              } else if (h.constraint) {
                expect(dropped).toBe("2BP01");
                reach.reach("constraint's index refused");
              } else {
                expect(dropped).toBeNull();
                reach.reach("user index dropped");
              }
              const duplicate = await both(`INSERT INTO ${t} (id, x, w) VALUES (9, 1, 1)`);
              reach.reach(duplicate === null ? "duplicate stored" : "duplicate refused");
              await same();
              if (h.checkpoint) await core.harness.path.recycleLog();
              reach.reach(h.checkpoint ? "checkpoint" : "WAL");
              await core.reopen();
              await same();
              expect(await both(`INSERT INTO ${t} (id, x, w) VALUES (10, 1, 1)`)).toBe(duplicate);
              expect(await both(`INSERT INTO ${t} (id, x, w) VALUES (11, NULL, 2)`)).toBeNull();
              await same();
            } finally {
              await core.close();
              await pg.exec(`DROP TABLE IF EXISTS ${t}; DROP TABLE IF EXISTS p`);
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
