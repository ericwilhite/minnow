/**
 * A trigger body whose query gives more than one result window of rows.
 *
 * Law: PostgreSQL runs the body of a row trigger to its end, whatever its query returns, and a
 * statement has its effect once. Here the rows come through a result window (2 MiB) that only
 * opens again as frames are given back, and the body writes only after its query has ended.
 */
import { expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const WIDE = 3_000_000;
interface Case {
  readonly fill: string;
  readonly body: string;
  readonly check: string;
  readonly rows: ReadonlyArray<readonly unknown[]>;
}
const CASES: Record<string, Case> = {
  "UPDATE of one wide row": {
    fill: `INSERT INTO src VALUES (1, repeat('v', ${String(WIDE)}))`,
    body: "UPDATE src SET p = p || 'u' WHERE id > 0;",
    check: "SELECT count(*)::int, max(length(p)), max(right(p, 2)) FROM src",
    rows: [[1, WIDE + 1, "vu"]],
  },
  "UPDATE of many rows": {
    fill: "INSERT INTO src SELECT i, repeat('v', 1000) || i FROM generate_series(1, 6000) s(i)",
    body: "UPDATE src SET p = p || 'u' WHERE id > 0;",
    check: `SELECT count(*)::int, count(DISTINCT id)::int FROM src
            WHERE p = repeat('v', 1000) || id || 'u'`,
    rows: [[6000, 6000]],
  },
  "DELETE of many wide rows": {
    fill: "INSERT INTO src SELECT i, repeat('v', 100000) FROM generate_series(1, 40) s(i)",
    body: "DELETE FROM src WHERE length(p) = 100000 AND id > 1;",
    check: "SELECT id FROM src",
    rows: [[1]],
  },
  "INSERT of a subquery's value": {
    fill: `INSERT INTO src VALUES (1, repeat('v', ${String(WIDE)}))`,
    body: "INSERT INTO log (id, p) VALUES (NEW.id, (SELECT p FROM src WHERE id = 1));",
    check: "SELECT id, length(p) FROM log",
    rows: [[7, WIDE]],
  },
};
for (const [name, { fill, body, check, rows }] of Object.entries(CASES))
  for (const time of ["BEFORE", "AFTER"] as const)
    it(`${time}: ${name}`, async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        for (const sql of [
          "CREATE TABLE t (id INT PRIMARY KEY)",
          "CREATE TABLE src (id INT PRIMARY KEY, p TEXT)",
          "CREATE TABLE log (id INT, p TEXT)",
          fill,
          `CREATE TRIGGER z ${time} INSERT ON t FOR EACH ROW BEGIN ${body} END`,
        ])
          await db.execute(sql);
        await db.execute("INSERT INTO t VALUES (7)");
        expect((await db.query(check)).tuples()).toEqual(rows);
        expect((await db.query("SELECT id FROM t")).tuples()).toEqual([[7]]);
      } finally {
        await db.close();
      }
    });
