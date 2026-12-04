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
import { isMinted } from "../../engine/minted-names.js";
import { seedsFor } from "../../testing/seeds.js";
import {
  createReach,
  ALTER_DEPENDENCIES_REACH,
  ADDED_ENUM_REACH,
  DROP_COLUMN_DEPENDENTS_REACH,
  DROP_COLUMN_FK_SUPPORT_REACH,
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
  "refused: owned sequence in a view",
  "refused: owned sequence in a default",
  "owned sequence alone",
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
  // `serial` makes `w` own the sequence t_w_seq, which goes with it.
  const serial = c.other.includes("sequence");
  const setup = [
    "CREATE TABLE p (k int PRIMARY KEY)",
    `CREATE TABLE t (id int NOT NULL, w ${serial ? "serial" : "int"}, x int${generated}, ${constraints.join(", ")})`,
    ...onW.filter((d) => !ON_W[d].sql.startsWith("CONSTRAINT")).map((d) => ON_W[d].sql),
    ...(c.other === "view on another column" ? ["CREATE VIEW v AS SELECT x FROM t"] : []),
    ...(c.other === "refused: view" ? ["CREATE VIEW v AS SELECT id, w FROM t"] : []),
    ...(c.other === "refused: view of every column" ? ["CREATE VIEW v AS SELECT * FROM t"] : []),
    ...(c.other === "refused: owned sequence in a view"
      ? ["CREATE VIEW v AS SELECT nextval('t_w_seq') AS n"]
      : []),
    ...(c.other === "refused: owned sequence in a default"
      ? ["CREATE TABLE c (n bigint DEFAULT nextval('t_w_seq'))"]
      : []),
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
            // A surviving `serial` w would take nextval, which next/ does not run in DML yet
            // (0A000, sequences come with DML): name w, so the inserts test the constraints.
            const serialKept =
              c.other.includes("sequence") && !(drop.startsWith("ok") && c.end !== "rollback");
            const insert = (id: number, x: number) =>
              serialKept
                ? `INSERT INTO t (id, w, x) VALUES (${String(id)}, ${String(id + 100)}, ${String(x)})`
                : `INSERT INTO t (id, x) VALUES (${String(id)}, ${String(x)})`;
            for (const sql of [
              "SELECT * FROM t",
              "SELECT id FROM t WHERE x = 3",
              // A duplicate `x`: refused by a kept unique key only.
              insert(10, 2),
              // Breaks a kept CHECK (and foreign key).
              insert(11, -1),
              // Breaks a kept foreign key only.
              insert(12, 7),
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
              if (c.other === "view on another column" || c.other === "owned sequence alone")
                reach.reach(c.other);
              // Where a kept foreign key's support goes: the FK-support property below.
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

type Source = "primary" | "unique not null" | "unique nullable";
type Wider = "none" | "nullable" | "not null";
interface SupportCase {
  /** The foreign key `fk` is on `x`, or on `(x, y)`. */
  readonly wide: boolean;
  /** `PRIMARY KEY (key, w)`, or `UNIQUE (key, w)` with `w` NOT NULL or nullable. */
  readonly source: Source;
  /**
   * A key `fkw` on `(key, v)`, declared before `fk`: its built support can serve `fk` only when
   * `v` is NOT NULL (a row with `v` NULL has no posting in it).
   */
  readonly wider: Wider;
  /** A user's index on the key, plain or unique, made after the table: never a support. */
  readonly alternate: "none" | "index" | "unique index";
  /** A second key `fk2` on the same columns, which shares `fk`'s support. */
  readonly second: boolean;
  /** What holds the spelling next/ gave a support index it built before #111 r2 (S3). */
  readonly name: "free" | "index on another table" | "table" | "index on t";
  readonly cascade: boolean;
  readonly end: "autocommit" | "commit" | "rollback";
  readonly writeInTransaction: boolean;
  /** Drop `x` too in the same transaction: the support built for the first drop goes again. */
  readonly retire: boolean;
  readonly checkpoint: boolean;
}
const supportCase: fc.Arbitrary<SupportCase> = fc.record({
  wide: fc.boolean(),
  source: fc.constantFrom<Source>("primary", "unique not null", "unique nullable"),
  wider: fc.constantFrom<Wider>("none", "nullable", "not null"),
  alternate: fc.constantFrom("none" as const, "index" as const, "unique index" as const),
  second: fc.boolean(),
  name: fc.constantFrom(
    "free" as const,
    "index on another table" as const,
    "table" as const,
    "index on t" as const,
  ),
  cascade: fc.boolean(),
  end: fc.constantFrom("autocommit" as const, "commit" as const, "rollback" as const),
  writeInTransaction: fc.boolean(),
  retire: fc.boolean(),
  checkpoint: fc.boolean(),
});
const BASE = "t_fk_fkey_idx";

/**
 * A foreign key's support index at CREATE TABLE and across DROP COLUMN (#111 review and r2
 * ruling). Law: PostgreSQL refuses to delete a referenced parent row (23503, sql-createtable
 * REFERENCES), or cascades, whatever indexes the child has, and a row whose key holds NULL
 * references nothing (MATCH SIMPLE). PostgreSQL builds no index for a foreign key and lets a user
 * drop any index of the referencing table that no constraint owns, whatever foreign keys the table
 * has; DROP INDEX of a name no index holds is 42704. next/ finds referencing rows through the
 * support, whose postings omit a row with any NULL key component, so the support must hold every
 * referencing row, and it must be an index no DROP INDEX removes on its own: the table's primary
 * key when it starts with the key, else an index next/ built under a minted name (#109 S3), shared
 * with another key only when its other columns are NOT NULL. The expected support below follows
 * from that rule alone; it is observed in the catalog after reopening, and every answer, the user
 * index's DROP INDEX and the parent deletes after it included, is compared with PGlite.
 */
for (const seed of seedsFor("next-drop-column-fk-support", [0xb7ca, 0xb7cb]))
  it(`DROP COLUMN keeps a kept foreign key's support index complete (seed ${String(seed)})`, async () => {
    const pg = new PGlite(),
      reach = createReach("DROP COLUMN foreign-key support", DROP_COLUMN_FK_SUPPORT_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(supportCase, async (c) => {
          reach.beginHistory();
          const name = c.name;
          const inTx = c.end !== "autocommit",
            retire = c.retire && inTx,
            pk = c.source === "primary",
            key = c.wide ? "x, y" : "x",
            cols = c.wide ? "a, b" : "a",
            parent = (k: number) => (c.wide ? `(${String(k)}, 1)` : `(${String(k)})`),
            parent2 = (k: number) => (c.wide ? `(${String(k)}, 1, 1)` : `(${String(k)}, 1)`),
            v = c.wider === "not null" ? "1" : "NULL",
            cascade = c.cascade ? " ON DELETE CASCADE" : "";
          await pg.exec("ROLLBACK; DROP SCHEMA public CASCADE; CREATE SCHEMA public");
          let owner = await publicOwner(),
            db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
          const same = async (sql: string, label: string) => {
            const expected = await pgAnswer(pg, sql);
            expect(await nextAnswer(db, sql), `${label}: ${sql}`).toBe(expected);
            return expected;
          };
          /** Each key's support on `t`, or null for a key `t` does not have. */
          const supports = () => {
            const t = owner.core.harness.path.catalog.tableByName("t");
            const of = (keyName: string) => {
              const fk = t?.foreignKeys.find((candidate) => candidate.name === keyName);
              if (t === undefined || fk === undefined) return null;
              const index = t.indexes.find((candidate) => candidate.id === fk.supportIndexId);
              if (index === undefined) throw new Error("an enforced foreign key without support");
              return index;
            };
            return { fk: of("fk"), fkw: of("fkw"), fk2: of("fk2") };
          };
          try {
            for (const sql of [
              ...(name === "index on another table"
                ? ["CREATE TABLE z (i int)", `CREATE INDEX ${BASE} ON z (i)`]
                : []),
              ...(name === "table" ? [`CREATE TABLE ${BASE} (i int)`] : []),
              `CREATE TABLE p (a int${c.wide ? ", b int" : ""}, PRIMARY KEY (${cols}))`,
              `CREATE TABLE p2 (a int${c.wide ? ", b int" : ""}, c int, PRIMARY KEY (${cols}, c))`,
              // A key that references a user's unique index rather than a constraint.
              "CREATE TABLE s (a int)",
              "CREATE UNIQUE INDEX si ON s (a)",
              "CREATE TABLE c3 (x int REFERENCES s (a))",
              // Another child with two foreign keys whose supports next/ builds: two built
              // supports on one table, each under its own name.
              `CREATE TABLE t2 (id int PRIMARY KEY, x int, y int, v int, CONSTRAINT fk2 FOREIGN KEY (${key}) REFERENCES p (${cols}), CONSTRAINT fk3 FOREIGN KEY (v) REFERENCES t2 (id))`,
              `CREATE TABLE t (id int${pk ? "" : " PRIMARY KEY"}, x int, y int, w int${c.source === "unique nullable" ? "" : " NOT NULL"}, z text NOT NULL, n int, v int${c.wider === "not null" ? " NOT NULL" : ""}, ${pk ? `PRIMARY KEY (${key}, w)` : `CONSTRAINT t_src UNIQUE (${key}, w)`}, ${c.wider === "none" ? "" : `CONSTRAINT fkw FOREIGN KEY (${key}, v) REFERENCES p2 (${cols}, c), `}CONSTRAINT fk FOREIGN KEY (${key}) REFERENCES p (${cols})${cascade}${c.second ? `, CONSTRAINT fk2 FOREIGN KEY (${key}) REFERENCES p (${cols})${cascade}` : ""})`,
              ...(name === "index on t" ? [`CREATE INDEX ${BASE} ON t (id)`] : []),
              ...(c.alternate === "none"
                ? []
                : [
                    `CREATE ${c.alternate === "unique index" ? "UNIQUE " : ""}INDEX alt ON t (${key})`,
                  ]),
              `INSERT INTO p VALUES ${[3, 4, 5].map(parent).join(", ")}`,
              `INSERT INTO p2 VALUES ${[3, 4, 5].map(parent2).join(", ")}`,
              // Row 10 has a NULL in a nullable `w` and in `n`; row 12 a NULL key (no primary
              // key on it then).
              `INSERT INTO t VALUES (10, 3, 1, ${c.source === "unique nullable" ? "NULL" : "9"}, '1', NULL, ${v}), (11, 4, 1, 8, '2', 7, ${v})${pk ? "" : `, (12, NULL, 1, 7, '3', NULL, ${v})`}`,
              // Before any ALTER: the support CREATE TABLE chose must hold every referencing row.
              "BEGIN",
              "DELETE FROM p WHERE a = 3",
              "ROLLBACK",
            ])
              await same(sql, "setup");
            const built = owner.core.harness.path.catalog
              .tableByName("t2")
              ?.indexes.filter((index) => index.role === "foreignKey")
              .map((index) => index.name);
            expect(built?.length, "t2's two built supports").toBe(2);
            expect(built?.every(isMinted), "t2's built supports: minted").toBe(true);
            expect(new Set(built).size, "t2's built supports: two names").toBe(2);
            reach.reach("two built supports at once");
            const created = supports();
            // At CREATE TABLE: the primary key, else the wider key's built support when complete,
            // else one built for `fk`; a UNIQUE constraint or a user's index never.
            if (pk) {
              expect(created.fk?.name, "support at CREATE TABLE").toBe("t_pkey");
              reach.reach("primary key supports at CREATE TABLE");
            } else {
              expect(created.fk?.role, "support at CREATE TABLE").toBe("foreignKey");
              expect(isMinted(created.fk?.name ?? ""), "built at CREATE TABLE: minted").toBe(true);
              reach.reach("UNIQUE constraint passed over at CREATE TABLE");
              reach.reach("NULL key component");
              if (c.wider === "not null") {
                expect(created.fk?.id, "the wider key's complete support").toBe(created.fkw?.id);
                reach.reach("wider key's complete support shared");
              }
            }
            if (c.wider === "nullable") {
              expect(created.fk?.id, "the wider key's support, NULL suffix").not.toBe(
                created.fkw?.id,
              );
              reach.reach("wider key's support with a nullable suffix passed over");
            }
            if (c.second) {
              expect(created.fk2?.id, "the second key shares the support").toBe(created.fk?.id);
              reach.reach("second key shares the support");
            }
            if (inTx) await same("BEGIN", "begin");
            if (c.writeInTransaction && inTx) {
              await same(
                `INSERT INTO t VALUES (13, 5, 1, 6, '4', NULL, ${v})`,
                "write in the transaction",
              );
              reach.reach("written in the transaction");
            }
            const before = new Set(
              owner.core.harness.path.catalog.tableByName("t")?.indexes.map((index) => index.id),
            );
            await same("ALTER TABLE t DROP COLUMN w", "the drop");
            if (retire) await same("ALTER TABLE t DROP COLUMN x", "the second drop");
            if (inTx) await same(c.end === "commit" ? "COMMIT" : "ROLLBACK", c.end);
            if (c.checkpoint) await owner.core.harness.path.recycleLog();
            const core = owner.core;
            await db.close();
            await owner.close();
            owner = await publicOwner({ core });
            db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
            const after = supports();
            if (c.end === "rollback") {
              expect(after.fk?.id, "support after ROLLBACK").toBe(created.fk?.id);
              reach.reach("rolled back");
            } else if (retire) {
              expect(after.fk, "the foreign key went with x").toBeNull();
              if (pk && c.wider !== "not null") reach.reach("built and retired in one transaction");
            } else if (!pk) {
              expect(after.fk?.id, "the support survives the drop").toBe(created.fk?.id);
              reach.reach("support kept");
            } else {
              // The primary key went with w: the wider key's complete built support, else one
              // built now; never the user's index on the key.
              expect(after.fk?.role, "the support after the primary key went").toBe("foreignKey");
              expect(isMinted(after.fk?.name ?? ""), "the support after the drop: minted").toBe(
                true,
              );
              if (c.wider === "not null") {
                expect(after.fk?.id, "moved to the wider key's support").toBe(after.fkw?.id);
                reach.reach("support moved to another key's built index");
              } else {
                expect(before.has(after.fk?.id ?? -1), "a support built at ALTER").toBe(false);
                reach.reach("support built at ALTER");
              }
              if (c.alternate !== "none")
                reach.reach(
                  c.alternate === "index"
                    ? "user index on the key never supports"
                    : "user unique index on the key never supports",
                );
            }
            if (c.second && after.fk !== null)
              expect(after.fk2?.id, "the second key shares the support").toBe(after.fk.id);
            const deleted = await same("DELETE FROM p WHERE a = 3", "a referenced parent");
            if (deleted === "23503") reach.reach("referenced parent refused after reopen");
            else if (c.cascade && after.fk !== null && deleted.startsWith("ok"))
              reach.reach("parent delete cascaded after reopen");
            for (const sql of [
              "SELECT * FROM t",
              "SELECT * FROM p",
              ...(retire
                ? []
                : [
                    `INSERT INTO t (id, ${key}, z${c.wider === "not null" ? ", v" : ""}) VALUES (20, ${c.wide ? "9, 1" : "9"}, '5'${c.wider === "not null" ? ", 1" : ""})`,
                  ]),
            ])
              await same(sql, "after reopening");
            // The primary key's index goes only with its constraint (2BP01, dependency.c). On
            // `id` no foreign key needs it, so that rule alone refuses the drop.
            const pkeyDropped = await same("DROP INDEX t_pkey", "the primary key's index");
            if (!pk && pkeyDropped === "2BP01")
              reach.reach("primary key's index refused at DROP INDEX");
            // A user's unique index goes only with the keys that reference it.
            if ((await same("DROP INDEX si", "a referenced user's unique index")) === "2BP01")
              reach.reach("referenced user's unique index refused at DROP INDEX");
            // A later ALTER keeps the support rather than build another at every ALTER.
            if (after.fk !== null) {
              await same("ALTER TABLE t DROP COLUMN n", "a later ALTER");
              expect(supports().fk?.id, "the support kept at a later ALTER").toBe(after.fk.id);
            }
            // The user's index on the key is the user's to drop, and the key stays enforced.
            if (c.alternate !== "none") {
              const dropped = await same("DROP INDEX alt", "the user's index on the key");
              if (dropped.startsWith("ok") && after.fk !== null)
                reach.reach("user index dropped after ALTER");
              await same("DELETE FROM p WHERE a = 4", "a referenced parent after DROP INDEX alt");
              await same("SELECT * FROM t", "after DROP INDEX alt");
            }
            // The old spelling is the user's alone: free, DROP INDEX is 42704 and CREATE INDEX
            // takes it; taken by a user's index, DROP INDEX drops that index.
            if (name === "free") {
              const droppedOld = await same(`DROP INDEX ${BASE}`, "the old spelling, free");
              const createdIndex = await same(`CREATE INDEX ${BASE} ON t (id)`, "a user index");
              if (droppedOld === "42704" && createdIndex.startsWith("ok"))
                reach.reach("old spelling free: DROP 42704, CREATE succeeds");
              await same("SELECT * FROM t", "beside the user's index");
            }
            if (name === "index on t" || name === "index on another table") {
              const dropped = await same(`DROP INDEX ${BASE}`, "the user's index");
              if (dropped.startsWith("ok"))
                reach.reach("user index named like the base dropped after ALTER");
              await same("DELETE FROM p WHERE a = 5", "a referenced parent after the user's drop");
              await same("SELECT * FROM t", "after the user's drop");
            }
            reach.reach(name === "free" ? "base name free" : "base name taken");
            reach.reach(c.wide ? "two-column key" : "one-column key");
            reach.reach(c.checkpoint ? "checkpoint" : "WAL");
          } finally {
            await db.close();
            await owner.close();
          }
        }),
        { seed, numRuns: 120 },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 600_000);
