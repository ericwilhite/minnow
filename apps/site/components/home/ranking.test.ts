import { expect, it } from "vitest";
import { homeQueries, type HomeResult } from "../../bench/home-reads";
import { rankDatabases } from "./ranking";

function times(ms: number[], rows = 500_000, verified = true): HomeResult {
  return {
    version: "test",
    persistence: "storage",
    samples: 1,
    rows,
    queries: homeQueries.slice(0, ms.length).map(({ id }, index) => ({
      id,
      ms: ms[index] ?? NaN,
      verified,
    })),
  };
}

it("ranks the sum of all three large queries, leaving incomplete and invalid runs last", () => {
  const rows = rankDatabases("Query time", 6, {
    minnow: times([0.1, 0.2, 0.3], 50_000),
    duckdb: times([8, 1, 1]),
    sqlite: times([1, 2, 9]),
    indexeddb: times([1, 1]),
    pglite: times([0.1, 0.2, 0.3], 500_000, false),
    turso: times([1, 1, NaN]),
  });
  expect(rows.slice(0, 2).map(({ id }) => id)).toEqual(["duckdb", "sqlite"]);
});

it("keeps skipped databases behind pending and failed local runs", () => {
  const requested = [
    { id: "minnow" },
    { id: "sqlite" },
    { id: "duckdb" },
    { id: "turso" },
  ] as const;
  for (const results of [{}, { turso: { error: "unavailable" } }]) {
    const rows = rankDatabases("Query time", 4, results, requested);
    expect(rows.map(({ id }) => id)).toEqual(["minnow", "duckdb", "sqlite", "turso"]);
  }
});

it("orders memory by the 500k peak and bundle size by bytes, including the built-in API", () => {
  const memory = rankDatabases("Memory", 6);
  const sizes = rankDatabases("Bundle size", 6);
  const peaks = memory.map(({ memory }) => memory.find(({ rows }) => rows === 500_000)?.bytes);
  const bytes = sizes.map(({ bundle }) => bundle.totalGzipBytes);
  expect(peaks).toEqual([...peaks].sort((a, b) => Number(a) - Number(b)));
  expect(bytes).toEqual([...bytes].sort((a, b) => a - b));
  expect(bytes[0]).toBe(0);
  expect(rankDatabases("Bundle size", 2).map((row) => row.id)).toEqual(["indexeddb", "minnow"]);
  expect(rankDatabases("Memory", 2)).toEqual(memory.slice(0, 2));
  for (const count of [3, 4, 5]) {
    expect(rankDatabases("Bundle size", count)).toEqual(sizes.slice(0, count));
    expect(rankDatabases("Memory", count)).toEqual(memory.slice(0, count));
  }
});

it("keeps Minnow in the last visible slot when it ranks below the cutoff", () => {
  const results = {
    minnow: times([9, 9, 9]),
    duckdb: times([2, 2, 2]),
    sqlite: times([1, 1, 1]),
    pglite: times([3, 3, 3]),
    turso: times([4, 4, 4]),
    indexeddb: times([5, 5, 5]),
  };
  const ordered = ["sqlite", "duckdb", "pglite", "turso", "indexeddb"];
  for (const count of [2, 3, 4, 5, 6]) {
    const rows = rankDatabases("Query time", count, results);
    expect(rows.map((row) => row.id)).toEqual([...ordered.slice(0, count - 1), "minnow"]);
  }
});
