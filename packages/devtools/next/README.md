# Internal native devtools binding

This internal module provides the low-level session-scoped binding (`bindNativeDevtools`) used by
native tests and staged for the 1.0 package cutover. The released `@minnowdb/devtools` panel now
also accepts 1.0 `MinnowDatabase` and `MinnowDatabaseClient` targets directly via structural
adaptation in `src/target.ts` (preserving duplicate columns via `Result.tuples()`, keeping `BIGINT`,
`NUMERIC`, `TIMESTAMP`, `TIMESTAMPTZ`, `DATE`, and `TIME` values as exact strings without `Number()`
or `Date` precision/time-zone loss, and surfacing 1.0 `memoryStats`, `storageStats`, on-demand
`checkIntegrity`, and confirmed `reindex` in the Storage tab).

`bindNativeDevtools` uses the real native SQL facade, session-scoped catalog descriptions and
logical explain; the existing grid renders the canonical values through ordinal keys. Duplicate
headers stay visible and clipboard exports keep their positions. BIGINT, NUMERIC and microsecond
temporal text are never converted to Number or Date. Object rows on the canonical Result retain the
last label.

The preview is bounded to 1,000 rows and adds lazy display getters rather than retaining
another full payload cache. Each getter decodes only its positional cell through the internal
canonical decoder; off-screen rows stay undecoded. Results and the panel's presentation are caller-owned memory;
the new catalog/explain replies remain charged until receipt. Explain does not execute SQL or report
measured timings. Catalog FTS and trigger entries are definitions, not runtime health.

The binding owns its pending operations, not the database connection. Destroy cancels and
drains its work. Live queries throw `NativeDevtoolsNotBoundError` until B8 is bound. Row
editing, snapshot controls, the published panel switch and public exports remain separate.
