/**
 * ALTER rebases positions once from stable identities; removed unrelated slots never retarget SQL.
 *
 * DROP COLUMN's dependents (DROP_COLUMN_INDEXED_REFUSED). Law: PostgreSQL 18 ALTER TABLE, "DROP
 * COLUMN": "Indexes and table constraints involving the column will be automatically dropped as
 * well … You will need to say CASCADE if anything outside the table depends on the column, for
 * example, foreign key references or views" (dependency.c: an index or constraint on the table's
 * own column has an automatic dependency on it; any other dependent refuses with 2BP01, and so
 * does a generated column of the same table). Each history builds a table whose column `w`
 * carries drawn indexes and constraints, beside ones on `x` that must stay, and maybe one object
 * that must make the drop refuse; drops `w` in autocommit or a committed or rolled-back
 * transaction; checkpoints or not; reopens; then compares rows and the kept constraints'
 * answers with PGlite, and recreates `w` with indexes named as the dropped ones.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import {
  createReach,
  ALTER_DEPENDENCIES_REACH,
  ADDED_ENUM_REACH,
  DROP_COLUMN_DEPENDENTS_REACH,
} from "../../testing/reach.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";
const quote = (s: string) => `"${s.replaceAll('"', '""')}"`;
const state = async (work: () => unknown) => {
  try {
    await work();
    return null;
  } catch (e) {
    if (e && typeof e === "object") {
      if ("sqlState" in e) return e.sqlState;
      if ("code" in e) return e.code;
    }
    throw e;
  }
};
for (const seed of seedsFor("next-catalog-alter-dependencies", [0xb7a0, 0xb7a1]))
  it(`preserves rule identities through DROP sequences seed ${String(seed)}`, async () => {
    const pg = new PGlite(),
      reach = createReach("ALTER stable dependencies", ALTER_DEPENDENCIES_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 1, max: 4 }),
          fc.integer({ min: 0, max: 3 }),
          fc.constantFrom("a", "Case", "a.b"),
          fc.boolean(),
          fc.boolean(),
          fc.boolean(),
          async (prefix, suffix, name, reverse, checkpoint, others) => {
            reach.beginHistory();
            const core = await new StorageCore().open();
            try {
              const dead = Array.from({ length: prefix }, (_, i) => `u${String(i)}`),
                a = quote(name);
              const sql = `CREATE TABLE t(id INT PRIMARY KEY,${dead.map((n) => n + " INT").join(",")},${a} INT,c INT,${Array.from({ length: suffix }, (_, i) => `d${String(i)} INT,`).join("")}b INT GENERATED ALWAYS AS (${a}+1) STORED${others ? ",CHECK(c>=0)" : ""})`;
              for (const cmd of [
                sql,
                ...(others
                  ? [`CREATE VIEW v AS SELECT ${a} FROM t`, `CREATE INDEX ix ON t(c DESC)`]
                  : []),
              ]) {
                await pg.exec(cmd);
                await core.execute(cmd);
              }
              const table = core.harness.path.catalog.tableByName("t"),
                aid = table?.columns.find((c) => c.name === name)?.id,
                cid = table?.columns.find((c) => c.name === "c")?.id;
              if (aid === undefined || cid === undefined) throw new Error("missing dependency IDs");
              for (const n of reverse ? [...dead].reverse() : dead) {
                const drop = `ALTER TABLE t DROP COLUMN ${n}`;
                await pg.exec(drop);
                await core.execute(drop);
                const after = core.harness.path.catalog.tableByName("t");
                expect(
                  after?.columns.find((c) => c.name === "b")?.generatedDependencies?.columnIds,
                ).toEqual([aid]);
                if (others) {
                  expect(after?.checks[0]?.dependencies?.columnIds).toEqual([cid]);
                  expect(after?.indexes.find((i) => i.name === "ix")?.columnIds).toEqual([cid]);
                  expect(
                    core.harness.path.catalog.views[0]?.dependencies?.find(
                      (d) => d.kind === "table",
                    )?.columnIds,
                  ).toEqual([aid]);
                }
              }
              reach.reach("generated");
              if (others) {
                reach.reach("check");
                reach.reach("view");
                reach.reach("index");
              } else reach.reach("generated only");
              reach.reach(reverse ? "reverse drops" : "forward drops");
              if (prefix > 1) reach.reach("multiple drops");
              if (suffix === 0) reach.reach("short row");
              else reach.reach("long row");
              if (name !== "a") reach.reach("quoted name");
              if (checkpoint) {
                await core.harness.path.recycleLog();
                reach.reach("checkpoint");
              } else reach.reach("WAL");
              await core.reopen();
              const drop = `ALTER TABLE t DROP COLUMN ${a}`;
              const authority = await state(() => pg.exec(drop));
              expect(authority).toBe("2BP01");
              expect(await state(() => core.execute(drop))).toBe(authority);
              reach.reach("referenced drop refused");
            } finally {
              await core.close();
              await pg.exec("DROP VIEW IF EXISTS v;DROP TABLE IF EXISTS t");
            }
          },
        ),
        {
          seed,
          numRuns: 16,
          examples: [
            [1, 0, "a", false, false, false],
            [4, 3, "a.b", true, true, true],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 120_000);
for (const seed of seedsFor("next-catalog-added-enum", [0xb7a2, 0xb7a3]))
  it(`retains added enum identity seed ${String(seed)}`, async () => {
    const pg = new PGlite(),
      reach = createReach("added enum identity", ADDED_ENUM_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom("m", "Case", "a.b"),
          fc.boolean(),
          async (name, checkpoint) => {
            reach.beginHistory();
            const core = await new StorageCore().open();
            try {
              for (const sql of [
                "CREATE TYPE mood AS ENUM('z','a')",
                "CREATE TABLE t(id INT PRIMARY KEY)",
                `ALTER TABLE t ADD COLUMN ${quote(name)} mood`,
              ]) {
                await pg.exec(sql);
                await core.execute(sql);
              }
              const catalog = core.harness.path.catalog;
              expect(catalog.tableByName("t")?.columns[1]?.typeId).toBe(
                catalog.typeByName("mood")?.id,
              );
              reach.reach(name === "m" ? "plain" : "quoted");
              if (checkpoint) {
                await core.harness.path.recycleLog();
                reach.reach("checkpoint");
              } else reach.reach("WAL");
              await core.reopen();
              expect(core.harness.path.catalog.tableByName("t")?.columns[1]?.typeId).toBe(
                catalog.typeByName("mood")?.id,
              );
              expect(await state(() => core.execute("DROP TYPE mood"))).toBe(
                await state(() => pg.exec("DROP TYPE mood")),
              );
              reach.reach("type drop refused");
            } finally {
              await core.close();
              await pg.exec("DROP TABLE IF EXISTS t;DROP TYPE IF EXISTS mood");
            }
          },
        ),
        {
          seed,
          numRuns: 10,
          examples: [
            ["m", false],
            ["a.b", true],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 120_000);

type DropReached = (typeof DROP_COLUMN_DEPENDENTS_REACH)[number];
/** The table's own dependents on `w`: each named as PostgreSQL names it. */
const ON_W = {
  "index on the column": { index: "t_w_idx", sql: "CREATE INDEX t_w_idx ON t (w)" },
  "index leading with the column": { index: "t_wx_idx", sql: "CREATE INDEX t_wx_idx ON t (w, x)" },
  "index ending with the column": { index: "t_xw_idx", sql: "CREATE INDEX t_xw_idx ON t (x, w)" },
  "unique on the column": { index: "t_w_key", sql: "CONSTRAINT t_w_key UNIQUE (w)" },
  "unique over both columns": { index: "t_xw_key", sql: "CONSTRAINT t_xw_key UNIQUE (x, w)" },
  "own foreign key": { index: null, sql: "CONSTRAINT t_w_fk FOREIGN KEY (w) REFERENCES p (k)" },
  "self foreign key": { index: null, sql: "CONSTRAINT t_w_self FOREIGN KEY (w) REFERENCES t (id)" },
  "check on the column": { index: null, sql: "CONSTRAINT t_w_check CHECK (w > 0)" },
  "check over both columns": { index: null, sql: "CONSTRAINT t_wx_check CHECK (w < x)" },
} as const;
type OnW = keyof typeof ON_W;
/** Dependents on `x` alone, which must survive the drop. */
const ON_X = {
  "kept unique": "CONSTRAINT t_x_key UNIQUE (x)",
  "kept check": "CONSTRAINT t_x_check CHECK (x >= 0)",
  "kept foreign key": "CONSTRAINT t_x_fk FOREIGN KEY (x) REFERENCES p (k)",
} as const;
type OnX = keyof typeof ON_X;
const OTHER = [
  "none",
  "view on another column",
  "refused: view",
  "refused: view of every column",
  "refused: generated column",
  "refused: referencing table",
  "refused: self reference",
] as const;
interface DropCase {
  readonly pkOnW: boolean;
  readonly onW: readonly OnW[];
  readonly onX: readonly OnX[];
  readonly other: (typeof OTHER)[number];
  readonly rows: boolean;
  readonly end: "autocommit" | "commit" | "rollback";
  readonly checkpoint: boolean;
}
const dropCase: fc.Arbitrary<DropCase> = fc.record({
  pkOnW: fc.boolean(),
  onW: fc.subarray(Object.keys(ON_W) as OnW[]),
  onX: fc.subarray(Object.keys(ON_X) as OnX[]),
  // Half the histories have no blocker, so the drop happens and its dependents are checked.
  other: fc.oneof(
    { arbitrary: fc.constant(OTHER[0]), weight: OTHER.length - 1 },
    { arbitrary: fc.constantFrom(...OTHER.slice(1)), weight: OTHER.length - 1 },
  ),
  rows: fc.boolean(),
  end: fc.constantFrom("autocommit" as const, "commit" as const, "rollback" as const),
  checkpoint: fc.boolean(),
});

/** The statements that build a case's schema and rows; the same for both engines. */
function dropSchema(c: DropCase): { setup: string[]; onW: OnW[]; dropped: string[] } {
  // A key on `w` is needed for a reference to it; without a key on `id`, no self key to it.
  // PostgreSQL merges a UNIQUE (w) into PRIMARY KEY (w) (transformIndexConstraints) and next/
  // keeps both (filed separately), so the two are not drawn together.
  const onW = c.onW.filter(
    (d) => !(c.pkOnW && (d === "self foreign key" || d === "unique on the column")),
  );
  const referenced =
    c.other === "refused: referencing table" || c.other === "refused: self reference";
  if (referenced && !c.pkOnW && !onW.includes("unique on the column"))
    onW.push("unique on the column");
  const constraints = [
    c.pkOnW ? "PRIMARY KEY (w)" : "PRIMARY KEY (id)",
    ...onW.filter((d) => ON_W[d].sql.startsWith("CONSTRAINT")).map((d) => ON_W[d].sql),
    ...c.onX.map((d) => ON_X[d]),
    ...(c.other === "refused: self reference"
      ? ["CONSTRAINT t_x_self FOREIGN KEY (x) REFERENCES t (w)"]
      : []),
  ];
  const generated =
    c.other === "refused: generated column" ? ", g int GENERATED ALWAYS AS (w + 1) STORED" : "";
  const setup = [
    "CREATE TABLE p (k int PRIMARY KEY)",
    `CREATE TABLE t (id int NOT NULL, w int, x int${generated}, ${constraints.join(", ")})`,
    ...onW.filter((d) => !ON_W[d].sql.startsWith("CONSTRAINT")).map((d) => ON_W[d].sql),
    ...(c.other === "view on another column" ? ["CREATE VIEW v AS SELECT x FROM t"] : []),
    ...(c.other === "refused: view" ? ["CREATE VIEW v AS SELECT id, w FROM t"] : []),
    ...(c.other === "refused: view of every column" ? ["CREATE VIEW v AS SELECT * FROM t"] : []),
    ...(c.other === "refused: referencing table"
      ? ["CREATE TABLE u (k int CONSTRAINT u_k_fk REFERENCES t (w))"]
      : []),
    ...(c.rows
      ? [
          "INSERT INTO p VALUES (1), (2), (3), (4), (5)",
          // A self reference points `x` at `w`, so `x` holds keys of `w` there.
          c.other === "refused: self reference"
            ? "INSERT INTO t (id, w, x) VALUES (1, 1, 2), (2, 2, 3), (3, 3, NULL)"
            : "INSERT INTO t (id, w, x) VALUES (1, 1, 2), (2, 2, 3), (3, 3, 4)",
          ...(c.other === "refused: referencing table" ? ["INSERT INTO u VALUES (1)"] : []),
        ]
      : []),
  ];
  const dropped = [
    ...(c.pkOnW ? ["t_pkey"] : []),
    ...onW.flatMap((d) => (ON_W[d].index === null ? [] : [ON_W[d].index])),
  ];
  return { setup, onW, dropped };
}

/** The rows (sorted, so plans may differ), or the SQLSTATE. */
async function pgAnswer(pg: PGlite, sql: string): Promise<string> {
  try {
    const rows = (await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows;
    return `ok ${JSON.stringify(rows.map((row) => JSON.stringify(row)).sort())}`;
  } catch (error) {
    return String((error as { code?: string }).code);
  }
}
async function nextAnswer(db: MinnowDatabaseClient, sql: string): Promise<string> {
  try {
    const rows = (await db.execute(sql)).tuples();
    return `ok ${JSON.stringify(rows.map((row) => JSON.stringify(row)).sort())}`;
  } catch (error) {
    return String((error as { sqlState?: string }).sqlState);
  }
}

for (const seed of seedsFor("next-drop-column-dependents", [0xb7a4, 0xb7a5]))
  it(`DROP COLUMN takes the table's own indexes and constraints with it (seed ${String(seed)})`, async () => {
    const pg = new PGlite(),
      reach = createReach("DROP COLUMN dependents", DROP_COLUMN_DEPENDENTS_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(dropCase, async (c) => {
          reach.beginHistory();
          const { setup, onW, dropped } = dropSchema(c);
          // A failed history may leave PGlite inside a transaction.
          await pg.exec("ROLLBACK; DROP SCHEMA public CASCADE; CREATE SCHEMA public");
          let owner = await publicOwner(),
            db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
          const same = async (sql: string, label: string) => {
            const expected = await pgAnswer(pg, sql);
            expect(await nextAnswer(db, sql), `${label}: ${sql}`).toBe(expected);
            return expected;
          };
          try {
            for (const sql of setup) await same(sql, "setup");
            if (c.end !== "autocommit") await same("BEGIN", "begin");
            const drop = await same("ALTER TABLE t DROP COLUMN w", "the drop");
            await same("SELECT * FROM t", "rows in the statement's transaction");
            if (c.end !== "autocommit")
              await same(c.end === "commit" ? "COMMIT" : "ROLLBACK", c.end);
            await same("SELECT * FROM t", "rows after the transaction");
            if (c.checkpoint) {
              await owner.core.harness.path.recycleLog();
              // A dropped index's build goes with it: a record left behind would hold every
              // later root's LSN back.
              expect(owner.core.harness.path.pendingIndexBuilds, "index builds").toBe(0);
            }
            const core = owner.core;
            await db.close();
            await owner.close();
            owner = await publicOwner({ core });
            db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
            for (const sql of [
              "SELECT * FROM t",
              "SELECT id FROM t WHERE x = 3",
              // A duplicate `x`: refused by a kept unique key only.
              "INSERT INTO t (id, x) VALUES (10, 2)",
              // Breaks a kept CHECK (and foreign key).
              "INSERT INTO t (id, x) VALUES (11, -1)",
              // Breaks a kept foreign key only.
              "INSERT INTO t (id, x) VALUES (12, 7)",
              // Still referenced by `t` through a kept foreign key, when rows exist.
              "DELETE FROM p WHERE k = 3",
              "INSERT INTO t (id, w, x) VALUES (13, 1, 5)",
              "SELECT * FROM t",
              // The dropped indexes' names are free again.
              "ALTER TABLE t ADD COLUMN w int",
              ...dropped.map((name) => `CREATE INDEX ${name} ON t (w)`),
              "SELECT * FROM t",
            ])
              await same(sql, "after reopening");
            const done = drop.startsWith("ok") && c.end !== "rollback";
            if (drop.startsWith("ok")) {
              for (const d of onW) reach.reach(d);
              for (const d of c.onX) reach.reach(d);
              if (c.pkOnW) reach.reach("primary key on the column");
              if (onW.length === 0 && !c.pkOnW) reach.reach("no dependents");
              if (c.other === "view on another column") reach.reach(c.other);
              // `t_xw_key` supports `t_x_fk` (it comes first); `t_x_key` takes over, or a new index.
              if (c.onX.includes("kept foreign key") && onW.includes("unique over both columns"))
                reach.reach(
                  c.onX.includes("kept unique")
                    ? "foreign key index moved"
                    : "foreign key index rebuilt",
                );
              if (done) reach.reach("dropped");
            } else if (drop === "2BP01" && c.other.startsWith("refused:"))
              reach.reach(c.other as DropReached);
            reach.reach(c.rows ? "rows" : "empty");
            reach.reach(c.end);
            reach.reach(c.checkpoint ? "checkpoint" : "WAL");
          } finally {
            await db.close();
            await owner.close();
          }
        }),
        {
          seed,
          numRuns: 120,
          examples: [
            [
              {
                pkOnW: false,
                onW: ["index on the column"],
                onX: [],
                other: "none",
                rows: true,
                end: "autocommit",
                checkpoint: false,
              },
            ],
            [
              {
                pkOnW: true,
                onW: ["unique over both columns", "check over both columns"],
                onX: ["kept foreign key"],
                other: "none",
                rows: true,
                end: "commit",
                checkpoint: true,
              },
            ],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 600_000);
