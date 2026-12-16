import { describe, expect, it } from "vitest";
import rawMatrix from "../../../sql-feature-matrix.json";
import { MinnowDatabase } from "../owner/database.js";
import type { Param } from "../owner/api.js";
import { MemoryBackend } from "../storage/memory-store.js";

interface MatrixFeature {
  id: string;
  status: "supported" | "unsupported";
  example: string;
  /** Statements executed before the example, for examples that need prior state. */
  setup?: string[];
  /** Bound values for the example's placeholders, in order; an array binds under ANY/ALL. */
  params?: Param[];
  error?: string;
  notes?: string;
}

const matrix = rawMatrix as {
  features: MatrixFeature[];
};

function writesData(id: string): boolean {
  return (
    id.startsWith("mutation.") ||
    id.startsWith("ddl.") ||
    id.startsWith("trigger.") ||
    id.startsWith("transaction.")
  );
}

async function openReadFixture(): Promise<MinnowDatabase> {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await database.execute(
    "CREATE TABLE rows (region TEXT, amount DOUBLE PRECISION NOT NULL, active BOOLEAN NOT NULL, joined TIMESTAMPTZ)",
  );
  await database.execute(
    "INSERT INTO rows VALUES " +
      "('west', 10, TRUE, TIMESTAMP '2026-01-02T00:00:00Z'), " +
      "('west', 6, FALSE, TIMESTAMP '2025-12-30T00:00:00Z'), " +
      "('east', 3, TRUE, TIMESTAMP '2026-02-01T00:00:00Z'), " +
      "(NULL, 8, TRUE, NULL)",
  );
  await database.execute(
    "CREATE TABLE dims (region TEXT, label TEXT, amount DOUBLE PRECISION NOT NULL)",
  );
  await database.execute(
    "INSERT INTO dims VALUES ('west', 'West Coast', 1), ('north', 'North', 2)",
  );
  return database;
}

async function openWriteFixture(): Promise<MinnowDatabase> {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await database.execute(
    "CREATE TABLE keyed (name TEXT PRIMARY KEY, score DOUBLE PRECISION NOT NULL, bonus DOUBLE PRECISION)",
  );
  await database.execute("INSERT INTO keyed VALUES ('x', 1, NULL), ('y', -1, NULL)");
  await database.execute("CREATE TABLE rows (region TEXT, amount DOUBLE PRECISION)");
  await database.execute("INSERT INTO rows VALUES ('west', 1), ('east', 2)");
  await database.execute("CREATE TABLE dims (region TEXT, label TEXT, amount DOUBLE PRECISION)");
  await database.execute(
    "INSERT INTO dims VALUES ('west', 'West Coast', 1), ('north', 'North', 2)",
  );
  return database;
}

describe("SQL feature matrix conformance", () => {
  const features = matrix.features;

  it("covers every feature with a unique identifier", () => {
    expect(features.length).toBeGreaterThan(40);
    expect(new Set(features.map(({ id }) => id)).size).toBe(features.length);
  });

  it("uses the PostgreSQL profile as its only compatibility taxonomy", () => {
    expect(features.filter((feature) => "feature" in feature)).toEqual([]);
  });

  it("explains every PostgreSQL form it does not support", () => {
    const unsupported = features.filter(({ status }) => status === "unsupported");
    for (const feature of unsupported) {
      expect(feature.error ?? "").not.toBe("");
      expect((feature.notes ?? "").length).toBeGreaterThan(20);
    }
  });

  it("executes every supported read example cleanly", async () => {
    const database = await openReadFixture();
    try {
      for (const feature of features.filter(
        ({ id, status }) => status === "supported" && !writesData(id),
      )) {
        const result = await database.query(feature.example, feature.params);
        expect(result.columns.length, feature.id).toBeGreaterThan(0);
      }
    } finally {
      await database.close();
    }
  });

  for (const feature of features.filter(
    ({ id, status }) => status === "supported" && writesData(id),
  )) {
    it(`executes supported ${feature.id}`, async () => {
      const database = await openWriteFixture();
      try {
        for (const statement of feature.setup ?? []) await database.execute(statement);
        const result = await database.execute(feature.example, feature.params);
        expect(result.command.length).toBeGreaterThan(0);
        try {
          await database.execute("ROLLBACK");
        } catch {
          // Not in a transaction.
        }
      } finally {
        await database.close();
      }
    });
  }

  for (const feature of features.filter(({ status }) => status === "unsupported")) {
    it(`rejects unsupported ${feature.id} explicitly`, async () => {
      const error = feature.error ?? "";
      const database = writesData(feature.id) ? await openWriteFixture() : await openReadFixture();
      try {
        for (const statement of feature.setup ?? []) await database.execute(statement);
        if (writesData(feature.id)) {
          await expect(database.execute(feature.example, feature.params)).rejects.toThrow(error);
        } else {
          await expect(database.query(feature.example, feature.params)).rejects.toThrow(error);
        }
      } finally {
        await database.close();
      }
    });
  }
});
