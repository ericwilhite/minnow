# @minnowdb/kysely

Run type-safe [Kysely](https://kysely.dev/) queries against Minnow's browser-local SQL engine.
Works with both a worker-backed `MinnowDatabaseClient` and a local `MinnowDatabase`.

```bash
npm install @minnowdb/core @minnowdb/kysely kysely
```

```ts
import { createKysely } from "@minnowdb/kysely";
import { column, schema, table } from "@minnowdb/core";

const appSchema = schema([
  table("orders", {
    id: column.integer().unique().autoIncrement(),
    total: column.numeric({ precision: 12, scale: 2 }).default("0"),
  }),
]);

await minnowDb.migrate(appSchema);

const db = createKysely({
  driver: minnowDb,
  schema: appSchema,
  resultDecoding: { numeric: "number", json: "parse", timestamp: "Date" },
});
```

- **Types from your schema:** `createKysely` and `InferKyselyDatabase` derive full table, view,
  insert, and aggregate types directly from your Minnow schema.
- **Exact 1.0 value types:** `BIGINT` → `bigint`, `NUMERIC` → exact `string` (or `number` with
  `resultDecoding`), `TIMESTAMP`/`TIMESTAMPTZ` → ISO 8601 microsecond `string` (or `Date`), `BYTEA`
  → `Uint8Array`, arrays → JS arrays.
- **Helpers included:** `jsonBuildObject`, `jsonBuildNullableObject`, `jsonArrayFrom`,
  `jsonObjectFrom`, `search.match()`, `search.rank()`, cursor `.stream()`,
  transactions/savepoints, and `createKyselyLiveQueries()`. Kysely's own `fn.jsonAgg()`,
  `fn.toJson()`, and `kysely/helpers/postgres` JSON helpers work too.
- **Clear refusals:** a form Minnow does not run, such as `replaceInto()` or a partial index, throws
  a `TypeError` that names it and says what to use instead.

Full guide: [minnowdb.com/docs/adapters/kysely](https://minnowdb.com/docs/adapters/kysely/).

## License

MIT
