/**
 * Column names that JavaScript objects already use ("__proto__", "constructor", "toString") are
 * ordinary quoted SQL names. Values, defaults, CHECK, generated columns, batch writes, rollback,
 * compaction and a reopen treat them as any other column.
 */
import { describe, expect, it } from "vitest";
import { createNextBackend } from "../../testing/next-driver.js";
import { MinnowDatabase } from "../owner/database.js";

const NAMES = ["__proto__", "constructor", "toString"] as const;

const own = (entries: ReadonlyArray<readonly [string, number]>): Record<string, number> =>
  Object.fromEntries(entries);

describe.each(["memory", "indexeddb", "opfs"] as const)("reserved column names on %s", (kind) => {
  it.each(NAMES)("keeps the column %s through writes, compaction and a reopen", async (name) => {
    const backend = await createNextBackend(kind);
    const read = `SELECT id, "${name}", doubled FROM t ORDER BY id`;
    let db = await MinnowDatabase.open({ backend });
    try {
      await db.execute(
        `CREATE TABLE t (id INTEGER PRIMARY KEY,
           "${name}" DOUBLE PRECISION NOT NULL DEFAULT 9 CHECK ("${name}" >= 0),
           doubled DOUBLE PRECISION GENERATED ALWAYS AS ("${name}" * 2) STORED)`,
      );
      await db.execute("INSERT INTO t VALUES (1, DEFAULT, DEFAULT)");
      await db.insert("t", [
        own([
          ["id", 2],
          [name, 19],
        ]),
      ]);
      await db.execute(`UPDATE t SET "${name}" = "${name}" + 1 WHERE id = 1`);
      await expect(
        db.transaction(async (tx) => {
          await tx.execute(`UPDATE t SET "${name}" = "${name}" + 2 WHERE id = 1`);
          expect((await tx.query(`${read} LIMIT 1`)).rows()).toEqual([
            own([
              ["id", 1],
              [name, 12],
              ["doubled", 24],
            ]),
          ]);
          throw new Error("roll back");
        }),
      ).rejects.toThrow("roll back");
      await expect(db.execute(`UPDATE t SET "${name}" = -1 WHERE id = 2`)).rejects.toMatchObject({
        sqlState: "23514",
      });
      await db.compact();
      await db.close();
      db = await MinnowDatabase.open({ backend });
      const rows = (await db.query(read)).rows();
      expect(rows).toEqual([
        own([
          ["id", 1],
          [name, 10],
          ["doubled", 20],
        ]),
        own([
          ["id", 2],
          [name, 19],
          ["doubled", 38],
        ]),
      ]);
      for (const row of rows) {
        expect(Object.hasOwn(row, name)).toBe(true);
        expect(Object.getPrototypeOf(row)).toBe(Object.prototype);
      }
      expect((await db.checkIntegrity()).ok).toBe(true);
    } finally {
      await db.close();
    }
  });
});
