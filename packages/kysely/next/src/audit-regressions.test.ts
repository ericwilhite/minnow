import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { NativeMinnowDialect } from "./index.js";

describe("kysely/next P1 audit regressions", () => {
  it("introspector reads autoIncrement/defaultSql from describeCatalog and adapter reports supportsMultipleConnections=false", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        "CREATE TABLE meta_t (id SERIAL PRIMARY KEY, status TEXT NOT NULL DEFAULT 'open')",
      );
      const dialect = new NativeMinnowDialect({ driver: db });
      expect(dialect.createAdapter().supportsMultipleConnections).toBe(false);
      const tables = await dialect.createIntrospector().getTables();
      const meta = tables.find((t) => t.name === "meta_t");
      expect(meta).toBeDefined();
      const idCol = meta?.columns.find((c) => c.name === "id");
      const statusCol = meta?.columns.find((c) => c.name === "status");
      expect(idCol?.isAutoIncrementing).toBe(true);
      expect(statusCol?.hasDefaultValue).toBe(true);
    } finally {
      await db.close();
    }
  });
});
