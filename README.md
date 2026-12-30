# Minnow `><(((('>`

**A browser-native columnar SQL database.** Minnow runs PostgreSQL-style SQL over durable OPFS or
IndexedDB storage — with no server, no WebAssembly binary, and no `SharedArrayBuffer` headers.

```bash
npm install @minnowdb/core
```

Visit [minnowdb.com](https://minnowdb.com) for the full documentation, a live SQL and TypeScript
console, and browser benchmarks.

> **Upgrading to 1.0:** 1.0 starts a new stored format. It does not open databases written by 0.x or
> by the 1.0 betas: it refuses them (`LegacyDataError` or `DurableFormatError`) and leaves their data
> unchanged. From `1.0.0` on, later releases upgrade your databases automatically when they open.
> See [Moving data from a beta](https://minnowdb.com/docs/reference/versioning/#moving-data-from-a-beta)
> and the [Changelog](https://minnowdb.com/docs/changelog/).

## Why Minnow

- **PostgreSQL-style SQL.** Joins, CTEs, window functions, grouping sets, upserts, `RETURNING`,
  triggers, stored generated columns, full-text search (`MATCH` / `BM25`), exact `NUMERIC`,
  `JSON`/`JSONB`, `ARRAY`, `ENUM`, `UUID`, `BYTEA` (through the schema DSL), sequences, and
  savepoints. See the
  [PostgreSQL compatibility matrix](https://minnowdb.com/docs/sql/feature-matrix/).
- **Fast local analytics & point lookups.** Columnar compressed storage reads only the columns a
  query uses, skips non-matching segments, and accelerates selective filters and sorts with
  secondary indexes.
- **Lock-free concurrent reads across tabs.** One elected Web Worker owns OPFS or IndexedDB storage
  while every tab reads from MVCC snapshots in parallel without waiting behind writes. Failover,
  WAL replay, and exactly-once write retries happen automatically when tabs close or reload.
- **Plain JavaScript — zero Wasm ceremony.** No `.wasm` downloads, compile delays, or `COOP`/`COEP`
  response headers. Non-owner tabs load only the thin client.
- **Bounded memory with disk spilling.** One `memoryLimitBytes` cap (512 MiB default, less on low-memory phones) governs
  memtables, caches, query operators, and live queries — spilling large sorts, joins, aggregates,
  and windows to storage and refusing queries whose fixed operator minimum exceeds the cap instead
  of crashing tabs.
- **Resilient by default.** Dual checksummed root & log-header slots self-heal torn writes on open,
  `checkIntegrity()` verifies storage and logical index health online, `reindex()` rebuilds
  secondary indexes without downtime, and portable snapshots export/import full databases cleanly.
- **Direct SQL, batch CRUD, Kysely & React.** Use SQL directly, stream frames with `cursor()`,
  bulk-load with columnar `insert`/`upsert`/`update`/`delete`, build type-safe queries with
  `@minnowdb/kysely`, and subscribe reactively with `liveQuery()` and `@minnowdb/react`.

Minnow is a single-device local database, not a server or sync service. See
[Compare alternatives](https://minnowdb.com/docs/comparison/) to see when another tool fits better.

## Packages

| Package              | Purpose                                                                                   |
| -------------------- | ----------------------------------------------------------------------------------------- |
| `@minnowdb/core`     | SQL engine, worker client, multi-tab broker, schema DSL, storage backends, and snapshots. |
| `@minnowdb/kysely`   | Kysely dialect with typed JSON, full-text search, streaming, and live queries.            |
| `@minnowdb/react`    | React hooks (`useLiveQuery`, `useSuspenseLiveQuery`, `useLiveSelector`) for live queries. |
| `@minnowdb/export`   | Streaming CSV and NDJSON `ReadableStream` exporters over query cursors.                   |
| `@minnowdb/devtools` | Embeddable SQL console, table explorer, and snapshot panel.                               |

Start with [Installation](https://minnowdb.com/docs/installation/) and the
[Quickstart](https://minnowdb.com/docs/first-query/). For coding agents, use
[llms.txt](https://minnowdb.com/llms.txt) or paste
[agent-rules.md](https://minnowdb.com/agent-rules.md) into your repo.

## Development

```bash
pnpm install
pnpm test                  # unit tests and standard SQLLogicTest profile
pnpm run check:fast        # static checks + diff-affected unit tests (runs on push)
pnpm run check             # full format, types, lint, build, API contract, and SQL suites
pnpm run test:browser      # real-browser library, multi-tab, and site Playwright suites
pnpm run test:consumer     # pack tarballs and test in a clean Vite consumer app
pnpm run release:preflight # verify versions, API contract, tarballs, npm dry-run, and consumer smoke
pnpm run site:dev          # docs site, live console, and browser benchmarks
pnpm run benchmark:browser # Chromium OPFS benchmarks vs SQLite-Wasm and DuckDB-Wasm
```

## License

MIT — see [LICENSE](LICENSE).
