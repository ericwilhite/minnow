import recorded from "../components/home/recorded.json";
import { expect, it } from "vitest";
import { referenceQueryDefinitions } from "./worker/reference-suite";
import {
  homeEngines,
  homeQueries,
  homeRunOrder,
  homeSizes,
  chartRows,
  type HomeResult,
} from "./home-reads";

it("compares five SQL engines and native IndexedDB without reordering the runs", () => {
  const ids = homeEngines.map(({ id }) => id);
  expect(ids).toEqual(["minnow", "duckdb", "sqlite", "pglite", "turso", "indexeddb"]);
  expect(homeRunOrder.map(({ id }) => id).sort()).toEqual([...ids].sort());
});

it("uses the same SQL in every SQL engine for customer totals, net sales and product rankings", () => {
  const definitions = referenceQueryDefinitions(100_000);
  const selected = homeQueries.map(({ id }) => definitions.find((query) => query.id === id));
  expect(selected.map((query) => query?.id)).toEqual(["q4", "q5", "q7"]);
  for (const query of selected) expect(query?.engineSql).toBeUndefined();
  expect(selected[0]?.tables).toEqual(["customers", "orders", "payments"]);
  expect(selected[1]?.sql).toContain("GROUP BY p.category");
  expect(selected[2]?.sql).toContain("DENSE_RANK()");
});

it("scales bars to the slowest verified time in the selected query only", () => {
  const result = (time: number, verified = true): HomeResult => ({
    version: "test",
    persistence: "storage",
    samples: 7,
    rows: 95616,
    queries: [
      { id: "q4", sql: "SELECT", ms: time, verified },
      { id: "q5", sql: "SELECT", ms: 500, verified: true },
    ],
  });
  const [rows, large] = chartRows(
    [
      { minnow: result(1), sqlite: result(0.5), pglite: result(10, false), duckdb: result(2) },
      { minnow: result(20) },
    ],
    "q4",
    { engines: homeEngines },
  );
  expect(large?.[0]?.percent).toBe(100);
  if (!rows) throw new Error("Missing small series");
  expect(rows.map((row) => [row.id, row.ms, row.percent])).toEqual([
    ["minnow", 1, 5],
    ["duckdb", 2, 10],
    ["sqlite", 0.5, 2.5],
    ["pglite", undefined, 0],
    ["turso", undefined, 0],
    ["indexeddb", undefined, 0],
  ]);
  expect(rows.find(({ id }) => id === "pglite")?.error).toBeTruthy();
});

it("rescales the chart to the visible engines when IndexedDB is collapsed", () => {
  const result = (ms: number): HomeResult => ({
    version: "test",
    persistence: "storage",
    samples: 7,
    rows: 50_000,
    queries: [{ id: "q4", ms, verified: true }],
  });
  const data = [{ minnow: result(1), turso: result(10), indexeddb: result(100) }];
  const [collapsed] = chartRows(data, "q4");
  const [expanded] = chartRows(data, "q4", { engines: homeEngines });
  const [pair] = chartRows(data, "q4", { engines: homeEngines.slice(0, 2) });
  expect(pair?.map((row) => row.id)).toEqual(["minnow", "duckdb"]);
  expect(pair?.[0]?.percent).toBe(100);
  expect(collapsed?.find(({ id }) => id === "turso")?.percent).toBe(100);
  expect(collapsed?.find(({ id }) => id === "indexeddb")).toBeUndefined();
  expect(expanded?.find(({ id }) => id === "turso")?.percent).toBe(10);
  expect(expanded?.find(({ id }) => id === "indexeddb")?.percent).toBe(100);
});

it("compares growth against each database's own small result on a shared scale", () => {
  const result = (ms: number, verified = true): HomeResult => ({
    version: "test",
    persistence: "storage",
    samples: 7,
    rows: 100,
    queries: [{ id: "q4", ms, verified }],
  });
  const [small, large] = chartRows(
    [
      { minnow: result(2), duckdb: result(1), sqlite: result(2, false) },
      { minnow: result(6), duckdb: result(8), sqlite: result(10) },
    ],
    "q4",
    { relative: true },
  );
  expect(small?.[0]).toMatchObject({ growth: 1, percent: 12.5 });
  expect(large?.[0]).toMatchObject({ growth: 3, percent: 37.5 });
  expect(large?.[1]).toMatchObject({ growth: 8, percent: 100 });
  expect(large?.[2]?.growth).toBeUndefined();
  expect(large?.[2]?.percent).toBe(0);
});

it("distinguishes pending, failed and invalid measurements without drawing a false zero", () => {
  const [rows] = chartRows(
    [
      {
        sqlite: { error: "OPFS unavailable" },
        minnow: {
          version: "test",
          persistence: "storage",
          samples: 7,
          rows: 95616,
          queries: [{ id: "q5", sql: "SELECT", ms: NaN, verified: true }],
        },
      },
    ],
    "q5",
  );
  if (!rows) throw new Error("Missing series");
  expect(rows.every((row) => row.ms === undefined && row.percent === 0)).toBe(true);
  expect(rows[0]?.error).toBeTruthy();
  expect(rows[1]?.error).toBeUndefined();
  expect(rows[2]?.error).toBe("OPFS unavailable");
});

it("publishes three verified runs and averages only comparable measurements", () => {
  expect(recorded.runs).toBe(3);
  for (const { id: size, rows, scale } of homeSizes) {
    const definitions = referenceQueryDefinitions(1_000 * scale);
    for (const { id } of homeEngines) {
      const memory = recorded.memory[size][id];
      expect(memory).toHaveLength(recorded.runs);
      for (const run of memory) {
        expect(run.baselineBytes).toBeGreaterThan(0);
        expect(run.peakBytes).toBeGreaterThan(run.baselineBytes);
        expect(run.samples).toBeGreaterThan(2);
      }
      const data = recorded.results[size][id];
      expect(data.rows).toBe(rows);
      expect(data.samples).toBe(7);
      expect(data.queries.map((query) => query.id)).toEqual(homeQueries.map((query) => query.id));
      for (const query of data.queries) {
        const definition = definitions.find((candidate) => candidate.id === query.id);
        expect(recorded.sql[query.id as keyof typeof recorded.sql]).toEqual(definition?.sql);
        expect(query.verified).toBe(true);
        expect(query.mediansMs).toHaveLength(recorded.runs);
        for (const time of query.mediansMs) expect(time).toBeGreaterThan(0);
        expect(query.ms).toBeCloseTo(
          query.mediansMs.reduce((sum, value) => sum + value, 0) / recorded.runs,
          9,
        );
      }
    }
  }
});
