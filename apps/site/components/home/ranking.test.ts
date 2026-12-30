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
  const rows = rankDatabases("Query time", {
    minnow: times([0.1, 0.2, 0.3], 50_000),
    duckdb: times([8, 1, 1]),
    sqlite: times([1, 2, 9]),
    pglite: times([0.1, 0.2, 0.3], 500_000, false),
  });
  expect(rows.slice(0, 2).map(({ id }) => id)).toEqual(["duckdb", "sqlite"]);
});

it("keeps skipped databases behind pending and failed local runs", () => {
  const requested = [{ id: "minnow" }, { id: "sqlite" }, { id: "duckdb" }] as const;
  for (const results of [{}, { sqlite: { error: "unavailable" } }]) {
    const rows = rankDatabases("Query time", results, requested);
    expect(rows.map(({ id }) => id)).toEqual(["minnow", "duckdb", "sqlite", "pglite"]);
  }
});

it("orders memory by the 500k peak and bundle size by gzip bytes across all four engines", () => {
  const memory = rankDatabases("Memory");
  const sizes = rankDatabases("Bundle size");
  expect(memory).toHaveLength(4);
  expect(sizes).toHaveLength(4);
  const peaks = memory.map(({ memory }) => memory.find(({ rows }) => rows === 500_000)?.bytes);
  const bytes = sizes.map(({ bundle }) => bundle.totalGzipBytes);
  expect(peaks).toEqual([...peaks].sort((a, b) => Number(a) - Number(b)));
  expect(bytes).toEqual([...bytes].sort((a, b) => a - b));
});
