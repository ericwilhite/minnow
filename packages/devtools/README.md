# @minnowdb/devtools

An embeddable SQL console, table explorer, and snapshot panel for Minnow. Mount it as a floating
drawer in development or inline inside an app.

```bash
npm install @minnowdb/core@beta @minnowdb/devtools@beta
```

```ts
import { mountMinnowDevtools } from "@minnowdb/devtools";

if (import.meta.env.DEV) mountMinnowDevtools(db);
```

- Attaches to any `MinnowDatabaseClient` or `MinnowDatabase`.
- Interactive SQL editor with diagnostics, `EXPLAIN`, sortable results, CSV/JSON export, and query
  history.
- Table explorer with filtering, sorting, foreign-key navigation, live updates, and inline row
  editing.
- Live `storageStats()` inspection and portable snapshot export/restore.
- Framework-agnostic `<minnow-devtools>` custom element (`defineMinnowDevtools()`),
  `mode: "inline"`, and `permissions: { write: false }` read-only mode.

Full guide and live demo: [minnowdb.com/docs/devtools](https://minnowdb.com/docs/devtools/).

## License

MIT
