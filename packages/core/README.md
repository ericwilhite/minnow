# @minnowdb/core

A browser-native columnar SQL database. Run PostgreSQL-style SQL over durable OPFS or IndexedDB
storage with no server, no WebAssembly binary, and no `SharedArrayBuffer` headers.

```bash
npm install @minnowdb/core
```

- PostgreSQL-style SQL (`query()`, `execute()`, `cursor()`, `prepare()`, `transaction()`) plus
  columnar-first `Result` views (`.rows()`, `.tuples()`, `.column()`).
- Direct batch CRUD (`insert()`, `upsert()`, `update()`, `delete()`) with `ColumnarInput` support.
- Single elected owner worker + SharedWorker broker for lock-free concurrent reads across tabs,
  automatic failover, and exactly-once writes.
- OPFS (default) and IndexedDB (automatic fallback) extent-space storage with WAL recovery, dual
  checksummed root slots, `checkIntegrity()`, online `reindex()`, and portable snapshots.
- Single `memoryLimitBytes` cap (128 MiB default) with automatic disk spilling and `AbortSignal`
  cancellation.
- Built-in full-text search (`MATCH` / `BM25`), reactive `liveQuery()` stores, and TypeScript
  schema declarations + migrations.

Full documentation: [minnowdb.com/docs](https://minnowdb.com/docs/) |
[PostgreSQL compatibility](https://minnowdb.com/docs/sql/feature-matrix/) |
[Support & versioning](https://minnowdb.com/docs/reference/versioning/).

## License

MIT
