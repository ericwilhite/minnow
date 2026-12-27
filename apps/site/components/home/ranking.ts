import {
  homeEngines,
  homeQueries,
  homeSizes,
  verifiedTime,
  type HomeEngine,
  type HomeResults,
} from "../../bench/home-reads";
import sizes from "../bench/library-sizes.json";
import recorded from "./recorded.json";

export const metrics = ["Query time", "Memory", "Bundle size"] as const;
export type Metric = (typeof metrics)[number];

const resources = homeEngines.map(({ id, name }) => {
  const bundle =
    id === "indexeddb"
      ? { version: "Built-in API", totalGzipBytes: 0, assets: [] }
      : sizes.engines.find((engine) => engine.id === id);
  if (!bundle) throw new Error(`Missing bundle measurement for ${name}`);
  const memory = homeSizes.map(({ id: size, rows }) => {
    const runs = recorded.memory[size][id];
    const mean =
      runs.reduce((sum, run) => sum + run.peakBytes - run.baselineBytes, 0) / runs.length;
    return { size, rows, bytes: mean };
  });
  return { id, name, bundle, memory };
});

export type RankedDatabase = (typeof resources)[number];

function queryTotal(result: HomeResults[HomeEngine]) {
  if (!result || "error" in result || result.rows !== homeSizes[1].rows) return Infinity;
  let total = 0;
  for (const { id } of homeQueries) {
    const time = verifiedTime(result.queries.find((query) => query.id === id));
    if (time === undefined) return Infinity;
    total += time;
  }
  return total;
}

export function rankDatabases(
  metric: Metric,
  limit: number,
  large: HomeResults = recorded.results.large,
  requested: ReadonlyArray<{ id: HomeEngine }> = homeEngines,
) {
  const included = new Set((metric === "Query time" ? requested : homeEngines).map(({ id }) => id));
  function score(database: RankedDatabase) {
    if (metric === "Bundle size") return database.bundle.totalGzipBytes;
    if (metric === "Memory")
      return database.memory.find(({ size }) => size === "large")?.bytes ?? Infinity;
    return queryTotal(large[database.id]);
  }
  const ranked = [...resources]
    .sort((a, b) => Number(included.has(b.id)) - Number(included.has(a.id)) || score(a) - score(b))
    .map((database, index) => ({ ...database, rank: index + 1 }));
  const visible = ranked.slice(0, limit);
  const minnow = ranked.find(({ id }) => id === "minnow");
  if (minnow && minnow.rank > limit) visible[limit - 1] = minnow;
  return visible;
}
