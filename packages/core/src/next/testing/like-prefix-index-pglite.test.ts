/**
 * PostgreSQL differential + EXPLAIN tests for constant-prefix `LIKE` index range pushdown
 * (`packages/core/src/next/lower/access-path.ts`).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

async function queryObjects(
  db: MinnowDatabase,
  sql: string,
): Promise<Array<Record<string, unknown>>> {
  const res = await db.query(sql);
  const rows: Array<Record<string, unknown>> = [];
  for (let r = 0; r < res.rowCount; r++) {
    const obj: Record<string, unknown> = {};
    for (let c = 0; c < res.columns.length; c++) {
      const col = res.columns[c];
      if (col !== undefined) obj[col.name] = resultCell(res, r, c);
    }
    rows.push(obj);
  }
  return rows;
}

describe("LIKE constant-prefix index range pushdown (PGlite differential + EXPLAIN)", () => {
  it("uses indexRange in EXPLAIN for eligible LIKE prefixes and stays scan for non-eligible patterns", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, code TEXT, fixed_code CHAR(6))",
      );
      await db.execute("CREATE INDEX items_code ON items (code)");
      await db.execute("CREATE INDEX items_tenant_code ON items (tenant_id, code)");
      await db.execute("CREATE INDEX items_fixed ON items (fixed_code)");

      const expectRange = async (sql: string) => {
        const exp = await db.explain(sql);
        expect(exp.text, `expected indexRange for: ${sql}\n${exp.text}`).toContain("indexRange");
        expect(exp.text, `did not expect scan for: ${sql}\n${exp.text}`).not.toMatch(/\bscan\b/u);
      };
      const expectScan = async (sql: string) => {
        const exp = await db.explain(sql);
        expect(exp.text, `expected scan for: ${sql}\n${exp.text}`).toMatch(/\bscan\b/u);
        expect(exp.text, `did not expect indexRange for: ${sql}\n${exp.text}`).not.toContain(
          "indexRange",
        );
      };

      await expectRange("SELECT id, code FROM items WHERE code LIKE 'VIP-%'");
      await expectRange("SELECT id, code FROM items WHERE code LIKE 'VIP-%-end'");
      await expectRange("SELECT id, code FROM items WHERE code LIKE 'VIP-_'");
      await expectRange("SELECT id, code FROM items WHERE code LIKE 'VIP\\_%'");
      await expectRange("SELECT id, code FROM items WHERE code LIKE 'VIP!_%' ESCAPE '!'");
      await expectRange("SELECT id, code FROM items WHERE code LIKE 'VIP-exact'");
      await expectRange("SELECT id, code FROM items WHERE code LIKE 'café%'");
      await expectRange("SELECT id, code FROM items WHERE code LIKE '😀%'");
      await expectRange("SELECT id, code FROM items WHERE tenant_id = 1 AND code LIKE 'VIP-%'");

      // Must NOT push down ILIKE, NOT LIKE, leading wildcards, empty pattern, COLLATE, or CHAR(n).
      await expectScan("SELECT id, code FROM items WHERE code ILIKE 'VIP-%'");
      await expectScan("SELECT id, code FROM items WHERE code NOT LIKE 'VIP-%'");
      await expectScan("SELECT id, code FROM items WHERE code LIKE '%VIP'");
      await expectScan("SELECT id, code FROM items WHERE code LIKE '_VIP'");
      await expectScan("SELECT id, code FROM items WHERE code LIKE ''");
      await expectScan(`SELECT id, code FROM items WHERE code COLLATE "en-US" LIKE 'VIP-%'`);
      await expectScan("SELECT id, code FROM items WHERE fixed_code LIKE 'VIP-%'");
    } finally {
      await db.close();
    }
  });

  it("matches PostgreSQL on ASCII, UTF-8 multibyte/emoji, boundary code points, escapes, NULLs, and residual filters", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
    try {
      const setup = [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, code TEXT)",
        "CREATE INDEX items_code ON items (code)",
        "CREATE INDEX items_tenant_code ON items (tenant_id, code)",
      ];
      for (const stmt of setup) {
        await db.execute(stmt);
        await pg.exec(stmt);
      }

      const samples: Array<[number, number, string | null]> = [
        [1, 1, "VIP-"],
        [2, 1, "VIP-1"],
        [3, 1, "VIP-1-end"],
        [4, 1, "VIP-1-other"],
        [5, 1, "VIP-a"],
        [6, 1, "VIP-ab"],
        [7, 1, "VIP."],
        [8, 1, "VIP,"],
        [9, 1, "VIP_1"],
        [10, 1, "VIPx1"],
        [11, 1, "VIP\\1"],
        [12, 1, "vip-1"],
        [13, 1, "a\u007f"],
        [14, 1, "a\u007fz"],
        [15, 1, "a\u0080"],
        [16, 1, "a\ud7ffz"],
        [17, 1, "a\ue000"],
        [18, 1, "café"],
        [19, 1, "café-latte"],
        [20, 1, "cafê"],
        [21, 1, "😀"],
        [22, 1, "😀!"],
        [23, 1, "😁"],
        [24, 1, "a\u{10ffff}"],
        [25, 1, "a\u{10ffff}z"],
        [26, 1, "b"],
        [27, 1, "\u{10ffff}"],
        [28, 1, "\u{10ffff}tail"],
        [29, 1, ""],
        [30, 1, null],
        [31, 2, "VIP-1"],
        [32, 2, "VIP-2-end"],
        [33, 2, null],
        // Leading UTF-8 BOM (U+FEFF): TextDecoder must preserve it (ignoreBOM: true).
        [34, 1, "\ufeffabc"],
        [35, 1, "\ufeffabd"],
        [36, 1, "\ufeffb"],
        [37, 1, "abc"],
        [38, 2, "\ufeffabc"],
      ];

      for (const [id, tenantId, code] of samples) {
        await db.execute("INSERT INTO items VALUES ($1, $2, $3)", [id, tenantId, code]);
        await pg.query("INSERT INTO items VALUES ($1, $2, $3)", [id, tenantId, code]);
      }

      const queries = [
        "SELECT id, code FROM items WHERE code LIKE 'VIP-%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'VIP-%-end' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'VIP-_' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'VIP-%%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'VIP\\_%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'VIP\\\\%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'VIP!_%' ESCAPE '!' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'VIP\\%' ESCAPE '' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'VIP-1' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'NO-MATCH-%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'a\u007f%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'a\ud7ff%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'café%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE '😀%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'a\u{10ffff}%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE '\u{10ffff}%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE '' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE '%' ORDER BY id",
        "SELECT id, code FROM items WHERE code ILIKE 'vip-%' ORDER BY id",
        "SELECT id, code FROM items WHERE code NOT LIKE 'VIP-%' ORDER BY id",
        "SELECT id, code FROM items WHERE tenant_id = 1 AND code LIKE 'VIP-%' ORDER BY id",
        // Combined with explicit comparison bounds on the same column
        "SELECT id, code FROM items WHERE code LIKE 'VIP-%' AND code < 'ZZZ' ORDER BY id",
        "SELECT id, code FROM items WHERE code < 'ZZZ' AND code LIKE 'VIP-%' ORDER BY id",
        "SELECT id, code FROM items WHERE code > 'AAA' AND code LIKE 'VIP-%' ORDER BY id",
        // Leading U+FEFF (BOM) on single index, composite index, DESC, exact match, and non-BOM control
        "SELECT id, code FROM items WHERE code LIKE '\ufeffa%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE '\ufeffa%' ORDER BY id DESC",
        "SELECT id, code FROM items WHERE code LIKE '\ufeffabc' ORDER BY id",
        "SELECT id, code FROM items WHERE tenant_id = 1 AND code LIKE '\ufeffa%' ORDER BY id",
        "SELECT id, code FROM items WHERE code LIKE 'a%' ORDER BY id",
      ];

      // Verify leading U+FEFF uses indexRange and does not strip the BOM.
      const bomExp = await db.explain("SELECT id, code FROM items WHERE code LIKE '\ufeffa%'");
      expect(bomExp.text).toContain("indexRange");

      const utf8NoBom = new TextDecoder("utf-8", { ignoreBOM: true });
      const decodeHexUtf8 = (hex: string): string => {
        const bytes = new Uint8Array(hex.length / 2);
        for (let i = 0; i < bytes.length; i++) {
          bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
        }
        return utf8NoBom.decode(bytes);
      };

      for (const sql of queries) {
        const minnowRows = await queryObjects(db, sql);
        // PGlite's JS wire decoder strips leading U+FEFF (BOM), so read raw UTF-8 bytes from
        // PostgreSQL and decode with ignoreBOM: true to verify exact PostgreSQL behavior.
        const pgSql = sql.replace(
          "SELECT id, code FROM items",
          "SELECT id, encode(convert_to(code, 'UTF8'), 'hex') AS code_hex FROM items",
        );
        const pgRows = (await pg.query<{ id: number; code_hex: string | null }>(pgSql)).rows.map(
          (r) => ({
            id: r.id,
            code: r.code_hex === null ? null : decodeHexUtf8(r.code_hex),
          }),
        );
        expect(minnowRows, `mismatch for: ${sql}`).toEqual(pgRows);
      }

      // Trailing unescaped escape stays on scan and matches PostgreSQL: raises 22025 when reached,
      // and returns 0 rows when no row reaches the trailing escape.
      const trailingExp = await db.explain("SELECT id FROM items WHERE code LIKE 'VIP-%\\'");
      expect(trailingExp.text).not.toContain("indexRange");
      await expect(
        db.query("SELECT id FROM items WHERE code LIKE 'VIP-%\\'"),
      ).rejects.toMatchObject({ sqlState: "22025" });
      expect(await queryObjects(db, "SELECT id FROM items WHERE code LIKE 'NO-MATCH-%\\'")).toEqual(
        (await pg.query("SELECT id FROM items WHERE code LIKE 'NO-MATCH-%\\'")).rows,
      );

      // Invalid multi-character ESCAPE must still be rejected cleanly!
      await expect(
        db.query("SELECT id FROM items WHERE code LIKE 'NO-MATCH-%' ESCAPE 'ab'"),
      ).rejects.toThrow(/ESCAPE/i);

      // UPDATE and DELETE with indexed LIKE prefix match PostgreSQL too.
      const updateExp = await db.explain(
        "UPDATE items SET tenant_id = 9 WHERE code LIKE 'VIP-%-end'",
      );
      expect(updateExp.text).toContain("indexRange");
      const pgAllItems = async () =>
        (
          await pg.query<{ id: number; tenant_id: number; code_hex: string | null }>(
            "SELECT id, tenant_id, encode(convert_to(code, 'UTF8'), 'hex') AS code_hex FROM items ORDER BY id",
          )
        ).rows.map((r) => ({
          id: r.id,
          tenant_id: r.tenant_id,
          code: r.code_hex === null ? null : decodeHexUtf8(r.code_hex),
        }));

      await db.execute("UPDATE items SET tenant_id = 9 WHERE code LIKE 'VIP-%-end'");
      await pg.exec("UPDATE items SET tenant_id = 9 WHERE code LIKE 'VIP-%-end'");
      expect(await queryObjects(db, "SELECT id, tenant_id, code FROM items ORDER BY id")).toEqual(
        await pgAllItems(),
      );

      const deleteExp = await db.explain("DELETE FROM items WHERE code LIKE 'café%'");
      expect(deleteExp.text).toContain("indexRange");
      await db.execute("DELETE FROM items WHERE code LIKE 'café%'");
      await pg.exec("DELETE FROM items WHERE code LIKE 'café%'");
      expect(await queryObjects(db, "SELECT id, tenant_id, code FROM items ORDER BY id")).toEqual(
        await pgAllItems(),
      );

      const bomDeleteExp = await db.explain("DELETE FROM items WHERE code LIKE '\ufeffa%'");
      expect(bomDeleteExp.text).toContain("indexRange");
      await db.execute("DELETE FROM items WHERE code LIKE '\ufeffa%'");
      await pg.exec("DELETE FROM items WHERE code LIKE '\ufeffa%'");
      expect(await queryObjects(db, "SELECT id, tenant_id, code FROM items ORDER BY id")).toEqual(
        await pgAllItems(),
      );
    } finally {
      await db.close();
    }
  });
});
