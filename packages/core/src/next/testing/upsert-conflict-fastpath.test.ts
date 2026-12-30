/**
 * Verifies non-overlapping arbiter conflict skipping (`write/transaction.ts:conflicts`),
 * variable-length ascending `KeyDelta.addOrderedBatch` (`write/key-hash.ts`), and exact
 * PostgreSQL conflict/guard/duplicate/NULL/rollback semantics via seeded PGlite comparison.
 *
 * Law: PostgreSQL INSERT ... ON CONFLICT DO UPDATE / DO NOTHING semantics (including NULL
 * unique keys, within-batch duplicates, same-transaction conflicts, conflictWhere true/false/NULL,
 * and statement atomicity on UNIQUE violations).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { KeyDelta } from "../write/key-hash.js";
import { ViewIndex } from "../write/view.js";

const reach = createReach("next-upsert-conflict-fastpath", [
  "non-overlapping-skip",
  "varlen-ordered-batch",
  "overlapping-stored-and-mem",
  "same-tx-conflict",
  "batch-dup-conflict",
  "null-arbiter-key",
  "guard-false-or-null",
  "mid-batch-unique-rollback",
]);

let pg: PGlite;

beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);

afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

describe("non-overlapping arbiter skip and variable-length ascending KeyDelta batch", () => {
  it("skips resolveRange on strictly ascending non-overlapping upserts and uses addOrderedBatch for text PKs", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute(
        `CREATE TABLE docs (
          id TEXT PRIMARY KEY,
          flag BOOLEAN,
          val INTEGER NOT NULL,
          tag TEXT GENERATED ALWAYS AS (id || ':' || val::text) STORED
        )`,
      );
      await db.execute("CREATE INDEX idx_docs_tag ON docs (tag)");

      const resolveSpy = vi.spyOn(ViewIndex.prototype, "resolveRange");
      const orderedSpy = vi.spyOn(KeyDelta.prototype, "addOrderedBatch");
      try {
        // Chunk 1: empty table, strictly ascending variable-length text keys ("k_0" .. "k_2499" padded).
        const chunk1 = Array.from({ length: 1_200 }, (_, i) => ({
          id: `a_${String(i).padStart(6, "0")}`,
          flag: true,
          val: i,
        }));
        await db.transaction((tx) =>
          tx.upsert("docs", chunk1, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          }),
        );
        expect(
          resolveSpy,
          "empty-table ascending upsert must skip resolveRange",
        ).not.toHaveBeenCalled();
        const orderedTrue1 = orderedSpy.mock.results.filter(
          (r) => r.type === "return" && r.value,
        ).length;
        expect(orderedTrue1, "text PK must take addOrderedBatch fast path").toBeGreaterThan(0);
        reach.beginHistory();
        reach.reach("non-overlapping-skip");
        reach.reach("varlen-ordered-batch");

        // Compact chunk 1 so durable runs exist, then upsert strictly greater non-overlapping keys.
        await db.compact();
        resolveSpy.mockClear();
        orderedSpy.mockClear();
        const chunk2 = Array.from({ length: 1_200 }, (_, i) => ({
          id: `b_${String(i).padStart(6, "0")}_${"x".repeat(i % 7)}`,
          flag: i % 2 === 0,
          val: 10_000 + i,
        }));
        await db.transaction((tx) =>
          tx.upsert("docs", chunk2, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          }),
        );
        expect(
          resolveSpy,
          "non-overlapping ascending chunk above compacted runs must skip resolveRange",
        ).not.toHaveBeenCalled();
        const orderedTrue2 = orderedSpy.mock.results.filter(
          (r) => r.type === "return" && r.value,
        ).length;
        expect(
          orderedTrue2,
          "variable-length ascending text PK must use addOrderedBatch",
        ).toBeGreaterThan(0);

        // Verify exact row count and ordered range scan over the text PK.
        expect((await db.query("SELECT COUNT(*) AS n FROM docs")).rows()).toEqual([{ n: 2_400 }]);
        const sample = (
          await db.query("SELECT id, tag FROM docs WHERE id >= 'b_001197' ORDER BY id")
        ).rows();
        expect(sample).toEqual([
          { id: "b_001197_", tag: "b_001197_:11197" },
          { id: "b_001198_x", tag: "b_001198_x:11198" },
          { id: "b_001199_xx", tag: "b_001199_xx:11199" },
        ]);
      } finally {
        resolveSpy.mockRestore();
        orderedSpy.mockRestore();
      }
    } finally {
      await db.close();
    }
  });

  for (const seed of seedsFor("next-upsert-conflict-fastpath", [0x61c1, 0x61c2])) {
    it(`matches PostgreSQL across ascending, descending, duplicate, NULL, guarded, and same-tx upserts (seed ${String(seed)})`, async () => {
      const rand = mulberry32(seed);
      const ddl = `CREATE TABLE items (
        id TEXT PRIMARY KEY,
        code TEXT UNIQUE,
        flag BOOLEAN,
        val INTEGER NOT NULL,
        g TEXT GENERATED ALWAYS AS (id || '#' || val::text) STORED
      )`;
      await pg.exec(`DROP TABLE IF EXISTS items; ${ddl.replace("id TEXT", 'id TEXT COLLATE "C"')}`);
      const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      try {
        await db.execute(ddl);
        await db.execute("CREATE INDEX idx_items_g ON items (g)");

        const sqlPg = async (
          rows: ReadonlyArray<{
            id: string;
            code: string | null;
            flag: boolean | null;
            val: number;
          }>,
          mode: "pk_guard" | "code_nothing",
        ): Promise<string> => {
          const vals = rows
            .map(
              (r) =>
                `('${r.id}',${r.code === null ? "NULL" : `'${r.code}'`},${
                  r.flag === null ? "NULL" : r.flag ? "TRUE" : "FALSE"
                },${String(r.val)})`,
            )
            .join(",");
          const sql =
            mode === "pk_guard"
              ? `INSERT INTO items (id, code, flag, val) VALUES ${vals}
                 ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code, flag = EXCLUDED.flag, val = EXCLUDED.val
                 WHERE items.flag = TRUE`
              : `INSERT INTO items (id, code, flag, val) VALUES ${vals} ON CONFLICT (code) DO NOTHING`;
          return pg.exec(sql).then(
            () => "ok",
            (e: unknown) => (e as { code?: string }).code ?? "ERR",
          );
        };

        const runMinnow = async (
          rows: ReadonlyArray<{
            id: string;
            code: string | null;
            flag: boolean | null;
            val: number;
          }>,
          mode: "pk_guard" | "code_nothing",
        ): Promise<string> =>
          db
            .transaction(async (tx) => {
              if (mode === "pk_guard") {
                await tx.upsert("items", [...rows], {
                  conflictWhere: { column: "flag", operator: "=", value: true },
                });
              } else {
                const vals = rows
                  .map(
                    (r) =>
                      `('${r.id}',${r.code === null ? "NULL" : `'${r.code}'`},${
                        r.flag === null ? "NULL" : r.flag ? "TRUE" : "FALSE"
                      },${String(r.val)})`,
                  )
                  .join(",");
                await tx.execute(
                  `INSERT INTO items (id, code, flag, val) VALUES ${vals} ON CONFLICT (code) DO NOTHING`,
                );
              }
            })
            .then(
              () => "ok",
              (e: unknown) => (e as { sqlState?: string }).sqlState ?? "ERR",
            );

        // 1. Ascending non-overlapping batch with NULL codes and mixed flag (true/false/NULL).
        const b1 = Array.from({ length: 80 }, (_, i) => ({
          id: `a_${String(i).padStart(4, "0")}`,
          code: i % 4 === 0 ? null : `c_${String(i).padStart(4, "0")}`,
          flag: i % 3 === 0 ? true : i % 3 === 1 ? false : null,
          val: Math.floor(rand() * 100),
        }));
        expect(await runMinnow(b1, "pk_guard")).toBe(await sqlPg(b1, "pk_guard"));
        reach.beginHistory();
        reach.reach("null-arbiter-key");
        await db.compact();

        // 2. Descending non-overlapping batch above stored keys.
        const b2 = Array.from({ length: 40 }, (_, i) => {
          const n = 39 - i;
          return {
            id: `m_${String(n).padStart(4, "0")}`,
            code: n % 5 === 0 ? null : `cm_${String(n).padStart(4, "0")}`,
            flag: n % 2 === 0 ? true : false,
            val: Math.floor(rand() * 100),
          };
        });
        expect(await runMinnow(b2, "pk_guard")).toBe(await sqlPg(b2, "pk_guard"));

        // 3. Overlapping batch hitting compacted (a_*) AND memtable (m_*) rows with flag=true/false/NULL.
        const b3 = [
          { id: "a_0000", code: null, flag: true, val: 900 }, // flag=true -> updated
          { id: "a_0001", code: "c_0001", flag: true, val: 901 }, // flag=false -> skipped
          { id: "a_0002", code: "c_0002", flag: true, val: 902 }, // flag=NULL -> skipped
          { id: "m_0002", code: "cm_0002", flag: false, val: 903 }, // in memtable, flag=true -> updated
          { id: "m_0003", code: "cm_0003", flag: true, val: 904 }, // in memtable, flag=false -> skipped
          { id: "z_0001", code: null, flag: true, val: 905 }, // new row
        ];
        expect(await runMinnow(b3, "pk_guard")).toBe(await sqlPg(b3, "pk_guard"));
        reach.beginHistory();
        reach.reach("overlapping-stored-and-mem");
        reach.reach("guard-false-or-null");

        // 4. Within-batch duplicate on nullable UNIQUE arbiter (ON CONFLICT DO NOTHING) + NULL duplicates.
        const b4 = [
          { id: "n_0001", code: "dup_c", flag: true, val: 1 },
          { id: "n_0002", code: null, flag: true, val: 2 },
          { id: "n_0003", code: "dup_c", flag: true, val: 3 }, // dup of n_0001 -> skipped
          { id: "n_0004", code: null, flag: true, val: 4 }, // NULL != NULL -> inserted
        ];
        expect(await runMinnow(b4, "code_nothing")).toBe(await sqlPg(b4, "code_nothing"));
        reach.beginHistory();
        reach.reach("batch-dup-conflict");

        // 5. Same-transaction conflict (two upserts in one tx touching the same key).
        const st1 = [{ id: "tx_01", code: "txc_01", flag: true, val: 10 }];
        const st2 = [
          { id: "tx_01", code: "txc_01", flag: false, val: 20 },
          { id: "tx_02", code: "txc_02", flag: true, val: 30 },
        ];
        await db.transaction(async (tx) => {
          await tx.upsert("items", st1, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          });
          await tx.upsert("items", st2, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          });
        });
        await pg.exec("BEGIN");
        expect(await sqlPg(st1, "pk_guard")).toBe("ok");
        expect(await sqlPg(st2, "pk_guard")).toBe("ok");
        await pg.exec("COMMIT");
        reach.beginHistory();
        reach.reach("same-tx-conflict");

        // 6. Mid-batch UNIQUE violation on secondary unique index `code` -> full rollback (23505).
        const bFail = [
          { id: "fail_01", code: "unique_ok_1", flag: true, val: 1 },
          { id: "fail_02", code: "c_0001", flag: true, val: 2 }, // conflicts with a_0001.code
          { id: "fail_03", code: "unique_ok_3", flag: true, val: 3 },
        ];
        const mFail = await runMinnow(bFail, "pk_guard");
        const pFail = await sqlPg(bFail, "pk_guard");
        expect(mFail).toBe("23505");
        expect(mFail).toBe(pFail);
        reach.beginHistory();
        reach.reach("mid-batch-unique-rollback");

        // 7. Full state equality with PGlite (including stored generated column `g`).
        const got = (await db.query("SELECT id, code, flag, val, g FROM items ORDER BY id")).rows();
        const want = (
          await pg.query<{
            id: string;
            code: string | null;
            flag: boolean | null;
            val: number;
            g: string;
          }>("SELECT id, code, flag, val, g FROM items ORDER BY id")
        ).rows;
        expect(got).toEqual(want);
      } finally {
        await db.close();
      }
    }, 60_000);
  }
});
