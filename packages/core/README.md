# @minnowdb/core

A browser-native columnar SQL database. Run PostgreSQL-style SQL over durable OPFS or IndexedDB
storage with no server, no WebAssembly binary, and no `SharedArrayBuffer` headers.

```bash
npm install @minnowdb/core@beta
```

> **1.0 beta (`1.0.0-beta.3`):** Published under npm's `@beta` tag while `latest` stays on `0.x`.
> Opening a 0.x database name refuses immediately with `LegacyDataError` without mutating 0.x data.
> Stored format may still change during beta; automatic on-open upgrades lock in at `1.0.0` GA.

- PostgreSQL-style SQL (`query()`, `execute()`, `cursor()`, `prepare()`, `transaction()`) plus
  columnar-first `Result` views (`.rows()`, `.tuples()`, `.column()`).
- Direct batch CRUD (`insert()`, `upsert()`, `update()`, `delete()`) with `ColumnarInput` support.
- Single elected owner worker + SharedWorker broker for lock-free concurrent reads across tabs,
  automatic failover, and exactly-once writes.
- OPFS (default) and IndexedDB (automatic fallback) extent-space storage with WAL recovery, dual
  checksummed root slots, `checkIntegrity()`, online `reindex()`, and portable snapshots.
- Single `memoryLimitBytes` cap (256 MiB default, less on low-memory phones) with automatic disk spilling and `AbortSignal`
  cancellation.
- Built-in full-text search (`MATCH` / `BM25`), reactive `liveQuery()` stores, and TypeScript
  schema declarations + migrations.

Full documentation: [minnowdb.com/docs](https://minnowdb.com/docs/) |
[PostgreSQL compatibility](https://minnowdb.com/docs/sql/feature-matrix/) |
[Support & versioning](https://minnowdb.com/docs/reference/versioning/).

## License

MIT
