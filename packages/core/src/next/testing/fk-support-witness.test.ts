/**
 * A foreign key's built support index is never left behind unused (#111 r2 gate F1, its witness):
 * an ALTER of a table whose support is invalid keeps that support (an exact scan serves an invalid
 * one, access/catalog.ts), and a change that removes an enforced key drops the support it alone
 * used. Law: PostgreSQL builds no index for a foreign key, so no index of the rebuild's own may
 * outlive the key it served; an unrelated ALTER is a catalog change there. The generated property
 * is catalog-alter-dependencies.test.ts "keeps a built support exactly while a key uses it".
 */
import { expect, it } from "vitest";
import { EXECUTOR_COSTS } from "../exec/executor.js";
import { lowerMigrationStep } from "../lower/migration.js";
import { StorageCore } from "./storage-core.js";

const LONG = "x".repeat(13107);
const builtSupports = (core: StorageCore) =>
  core.harness.path.catalog.tableByName("t")?.indexes.filter((i) => i.role === "foreignKey") ?? [];
const sqlState = async (work: Promise<unknown>) => {
  try {
    await work;
    return "ok";
  } catch (error) {
    return String((error as { sqlState?: string }).sqlState);
  }
};

it("an ALTER keeps an invalid support and builds no other", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE p (k text PRIMARY KEY)");
    await core.execute("CREATE TABLE t (id int PRIMARY KEY, x text REFERENCES p (k), n int)");
    await core.execute("INSERT INTO p VALUES ($1), ('s')", [LONG]);
    await core.execute("INSERT INTO t VALUES (1, $1, 1), (2, 's', 1)", [LONG]);
    const [support] = builtSupports(core);
    expect(support?.invalid).toBe(true);
    for (const sql of [
      "ALTER TABLE t ADD COLUMN a int",
      "ALTER TABLE t RENAME COLUMN a TO b",
      "ALTER TABLE t DROP COLUMN n",
    ])
      await core.execute(sql);
    await core.reopen();
    expect(builtSupports(core).map((index) => index.id)).toEqual([support?.id]);
    expect(await sqlState(core.execute("DELETE FROM p WHERE k = $1", [LONG]))).toBe("23503");
    expect(await sqlState(core.execute("DELETE FROM p WHERE k = 's'"))).toBe("23503");
  } finally {
    await core.close();
  }
});

it("a migration that removes an enforced key drops its built support", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute("CREATE TABLE p (a int PRIMARY KEY)");
    await core.execute(
      "CREATE TABLE t (id int PRIMARY KEY, x int, CONSTRAINT fk FOREIGN KEY (x) REFERENCES p (a))",
    );
    await core.execute("INSERT INTO p VALUES (3)");
    await core.execute("INSERT INTO t VALUES (1, 3)");
    expect(builtSupports(core)).toHaveLength(1);
    const change = lowerMigrationStep(
      { kind: "alter-foreign-keys", tableName: "t", foreignKeys: [] },
      core.harness.path.catalog,
      core.lowerer,
      { statistics: { table: () => null }, costs: EXECUTOR_COSTS },
    );
    if (change === null) throw new Error("no migration change");
    await core.change(change);
    await core.reopen();
    expect(builtSupports(core)).toEqual([]);
    expect(await sqlState(core.execute("DELETE FROM p WHERE a = 3"))).toBe("ok");
    await core.execute("INSERT INTO t VALUES (2, 9)");
    await core.reopen();
    expect(builtSupports(core)).toEqual([]);
  } finally {
    await core.close();
  }
});
