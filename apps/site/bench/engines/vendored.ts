/**
 * Loading the comparison engines without bundling them.
 *
 * SQLite Wasm and PGlite both locate their own assets — `.wasm` modules, the OPFS async proxy
 * worker, PGlite's packed data directory — with `new URL(…, import.meta.url)` and dynamic
 * imports a bundler cannot follow. Bundled, those URLs point at nothing.
 *
 * So they are not bundled. `scripts/vendor-engines.mjs` copies each package's shipped browser
 * build into `public/vendor/`, and these imports name a URL, which the browser resolves natively
 * and the bundler is told to leave alone. Every asset beside the entry then resolves exactly as
 * the package expects.
 *
 * The imports stay dynamic, so a benchmark run that selects only Minnow downloads none of them.
 */
import type { Sqlite3Static } from "@sqlite.org/sqlite-wasm";
import type { PGlite as PGliteClass, types as pgTypes } from "@electric-sql/pglite";
import type * as DuckDB from "@duckdb/duckdb-wasm";
import type * as Arrow from "apache-arrow";

const TURSO_ENTRY = "/vendor/turso/main.es.js";
const SQLITE_ENTRY = "/vendor/sqlite/index.mjs";
const PGLITE_ENTRY = "/vendor/pglite/index.js";
const DUCKDB_VENDOR_DIR = "/vendor/duckdb/";

interface SqliteModule {
  default: (options?: { print?: (message: string) => void }) => Promise<Sqlite3Static>;
}

interface PgliteModule {
  PGlite: typeof PGliteClass;
  types: typeof pgTypes;
}

export interface DuckdbModule {
  duckdb: typeof DuckDB;
  arrow: typeof Arrow;
  bundles: DuckDB.DuckDBBundles;
}

export async function loadTurso(): Promise<typeof import("@tursodatabase/database-wasm")> {
  return import(/* webpackIgnore: true */ /* turbopackIgnore: true */ TURSO_ENTRY) as Promise<
    typeof import("@tursodatabase/database-wasm")
  >;
}

export async function loadSqlite(): Promise<SqliteModule["default"]> {
  const module = (await import(
    /* webpackIgnore: true */ /* turbopackIgnore: true */
    SQLITE_ENTRY
  )) as SqliteModule;
  return module.default;
}

export async function loadPglite(): Promise<PgliteModule> {
  return (await import(
    /* webpackIgnore: true */ /* turbopackIgnore: true */
    PGLITE_ENTRY
  )) as PgliteModule;
}

/**
 * Loads `@duckdb/duckdb-wasm` and `apache-arrow` lazily alongside local URLs for the
 * vendored EH and MVP worker/Wasm assets under `/vendor/duckdb/` (no CDN fetches).
 */
export async function loadDuckdb(): Promise<DuckdbModule> {
  // Import the explicit browser ESM entry: webpack's webworker target otherwise resolves
  // the package's `node` export condition (`duckdb-node.cjs`) instead of `browser`.
  const [duckdb, arrow] = await Promise.all([
    import("@duckdb/duckdb-wasm/dist/duckdb-browser"),
    import("apache-arrow"),
  ]);
  const locationHref =
    typeof self === "undefined"
      ? undefined
      : (self as { location?: { href?: string } }).location?.href;
  const base =
    typeof locationHref === "string"
      ? new URL(DUCKDB_VENDOR_DIR, locationHref).href
      : DUCKDB_VENDOR_DIR;
  return {
    duckdb,
    arrow,
    bundles: {
      mvp: {
        mainModule: `${base}duckdb-mvp.wasm`,
        mainWorker: `${base}duckdb-browser-mvp.worker.js`,
      },
      eh: {
        mainModule: `${base}duckdb-eh.wasm`,
        mainWorker: `${base}duckdb-browser-eh.worker.js`,
      },
    },
  };
}
