import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { Kysely, sql } from "kysely";
import { MinnowDialect, createKyselyLiveQueries } from "./index.js";

interface DB {
  items: { id: number; amount: string; payload: string };
}

describe("kysely P1 audit regressions", () => {
  it("removes individually closed live stores so live.refresh() succeeds", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const kysely = new Kysely<DB>({ dialect: new MinnowDialect({ driver: db }) });
    const live = createKyselyLiveQueries({ driver: db, db: kysely });
    try {
      await db.execute("CREATE TABLE items (id INT PRIMARY KEY, amount NUMERIC, payload JSONB)");
      await db.execute("INSERT INTO items VALUES (1, '12.50', '{\"ok\":true}')");

      const s1 = live(kysely.selectFrom("items").selectAll());
      const s2 = live(kysely.selectFrom("items").select("id"));
      await s1.close();
      // Previously, live.refresh() called s1.refresh() and rejected with "Live store is closed".
      await expect(live.refresh()).resolves.toBeUndefined();
      await s2.close();
    } finally {
      await live.close();
      await kysely.destroy();
      await db.close();
    }
  });

  it("decodes duplicate column names with the last column's decoder without __proto__ pollution", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const kysely = new Kysely<DB>({
      dialect: new MinnowDialect({
        driver: db,
        resultDecoding: { numeric: "number", json: "parse" },
      }),
    });
    try {
      const res = await sql<{ x: string; __proto__: unknown }>`
        SELECT '12.50'::NUMERIC AS x, 'plain-text'::TEXT AS x, '{"polluted":true}'::JSONB AS "__proto__"
      `.execute(kysely);
      const row = res.rows[0] as Record<string, unknown>;
      // Second column `x` is TEXT, so it must NOT be passed through column 0's NUMERIC decoder.
      expect(row.x).toBe("plain-text");
      expect(Object.prototype.hasOwnProperty.call(row, "__proto__")).toBe(true);
      expect((Object.getPrototypeOf(row) as Record<string, unknown>).polluted).toBeUndefined();
    } finally {
      await kysely.destroy();
      await db.close();
    }
  });
});
