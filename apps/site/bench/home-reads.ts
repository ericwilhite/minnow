/** Shared by the homepage and the worker. Keep the drivers and query definitions in the worker. */
export const homeQueries = [
  {
    id: "q4",
    label: "Top customers",
    description:
      "Join customers, orders and payments to find the 20 customers with the most captured revenue.",
  },
  {
    id: "q5",
    label: "Net sales",
    description: "Apply each line item's discount, then total net revenue by product category.",
  },
  {
    id: "q7",
    label: "Top products",
    description:
      "Rank products by gross revenue with DENSE_RANK and return the top three in each category.",
  },
] as const;

const minnow = { id: "minnow", name: "Minnow" } as const;
const sqlite = { id: "sqlite", name: "SQLite Wasm" } as const;
const duckdb = { id: "duckdb", name: "DuckDB-Wasm" } as const;
const pglite = { id: "pglite", name: "PGlite" } as const;

const turso = { id: "turso", name: "Turso Wasm" } as const;
const indexeddb = { id: "indexeddb", name: "IndexedDB" } as const;

// Keep reruns in the recorded sequence, independent of how the charts are ordered.
export const homeRunOrder = [minnow, sqlite, duckdb, pglite, turso, indexeddb] as const;
const sqlEngines = [minnow, duckdb, sqlite, pglite, turso] as const;
export const homeEngines = [...sqlEngines, indexeddb] as const;

export const homeSizes = [
  { id: "small", name: "Small", scale: 10, rows: 50_000 },
  { id: "large", name: "Large", scale: 100, rows: 500_000 },
] as const;
export type HomeSize = (typeof homeSizes)[number]["id"];
export type HomeEngine = (typeof homeEngines)[number]["id"];
export const homeDatasetId = "homepage";
export const homeLockName = (engine: HomeEngine) => `minnow-home-${engine}`;

export type HomeQuery = (typeof homeQueries)[number]["id"];
export interface HomeResult {
  version: string;
  persistence: string;
  samples: number;
  rows: number;
  queries: Array<{
    id: string;
    sql?: string | null;
    ms: number;
    verified: boolean;
    error?: string;
  }>;
}
export type HomeResults = Partial<Record<HomeEngine, HomeResult | { error: string }>>;

export function verifiedTime(query: HomeResult["queries"][number] | undefined) {
  return query?.verified && Number.isFinite(query.ms) && query.ms > 0 ? query.ms : undefined;
}

export function queryReading(result: HomeResults[HomeEngine], selected: HomeQuery) {
  if (!result) return { ms: undefined, error: undefined };
  if ("error" in result) return { ms: undefined, error: result.error };
  const query = result.queries.find((q) => q.id === selected);
  const ms = verifiedTime(query);
  const error =
    ms === undefined ? (query?.error ?? "Could not verify the result or its timing.") : undefined;
  return { ms, error };
}

// Both dataset sizes share a zero baseline and one maximum per query.
export function chartRows(
  series: HomeResults[],
  selected: HomeQuery,
  {
    relative = false,
    engines = sqlEngines,
  }: { relative?: boolean; engines?: ReadonlyArray<{ id: HomeEngine; name: string }> } = {},
) {
  const rows = series.map((results) =>
    engines.map(({ id, name }) => {
      return { id, name, ...queryReading(results[id], selected) };
    }),
  );
  const points = rows.map((set) =>
    set.map((row, index) => {
      const base = rows[0]?.[index]?.ms;
      const growth = base && row.ms ? row.ms / base : undefined;
      return { ...row, growth, value: relative ? growth : row.ms };
    }),
  );
  const max = Math.max(...points.flat().map(({ value }) => value ?? 0));
  return points.map((set) =>
    set.map((row) => ({ ...row, percent: row.value === undefined ? 0 : (row.value / max) * 100 })),
  );
}
