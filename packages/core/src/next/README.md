# `next/`: the Minnow 1.0 engine

This directory holds the Minnow 1.0 storage engine, vectorized SQL executor, planner lowering,
live-query runtime, and multi-tab ownership layer. Public package entry points in
`packages/core/package.json` re-export from `owner/entries/`. Public release notes live in
`apps/site/content/docs/changelog.mdx`; core design decisions live in
[`DECISIONS.md`](./DECISIONS.md).

## Module map

### Top-level contracts and leaves (`.`)

| File                                          | Responsibility                                                                                                                                                                                      |
| --------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `types.ts`                                    | Physical types (`Type`, SQL → physical mapping, column statistics types)                                                                                                                            |
| `errors.ts`                                   | Shared engine/owner/protocol errors (`UnsupportedPlanError`, `SessionLostError`, `OwnerUnresponsiveError`, `RequestExpiredError`, etc.)                                                             |
| `planning-error.ts`                           | `PlanningError` with SQLSTATE                                                                                                                                                                       |
| `storage-errors.ts`                           | Zero-dependency storage error classes (`SpaceFailedError`, `StoreQuotaError`, `SpillQuotaError`, `StoreCorruptionError`, `StoreConflictError`, `LegacyDataError`, `StorageUnresponsiveError`, etc.) |
| `snapshot-errors.ts`                          | Portable snapshot error classes (`SnapshotFormatError`, `SnapshotVersionError`, `ImportPublishedError`, `ImportNotPublishedError`, `ImportOutcomeUnknownError`, etc.)                               |
| `durable-format.ts`                           | Canonical durable format registry (`DURABLE_WRITER_VERSION = 16`, `DURABLE_READER_VERSION = 16`, `MANIFEST_FORMAT_VERSION = 19`, value and batch ceilings)                                          |
| `durable-value-format.ts`                     | Durable value encoding limits and constants                                                                                                                                                         |
| `temporal.ts`, `temporal-text.ts`             | `DATE`, `TIMESTAMP`, `TIMESTAMPTZ`, `TIME`, and `INTERVAL` representations (PostgreSQL 2000-01-01 epoch, ±infinity sentinels, ISO formatting)                                                       |
| `utf8.ts`, `buffer-brand.ts`, `store-name.ts` | UTF-8 helpers, non-shared buffer checks, and validated database name rules                                                                                                                          |
| `memory-values.ts`                            | Pure memory sizing helpers and `MemoryAdmissionError` shared with page-side live stores                                                                                                             |
| `signals.ts`, `task.ts`                       | Composite `AbortSignal` ownership and cooperative worker task yielding (`YIELD_INTERVAL_MS`)                                                                                                        |
| `fts-config.ts`, `full-text.ts`               | Shared full-text configuration and query helpers                                                                                                                                                    |

### Subdirectories

| Module     | What it owns                                                                                                                                                                                                                                                                                                                                                                              |
| ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `hash/`    | `xxHash32` checksums and byte-set helpers                                                                                                                                                                                                                                                                                                                                                 |
| `vector/`  | Byte-bounded columnar batches, flat/dictionary/constant vectors, validity bitmaps, exact int64, int128 decimals, array values, UTF-8 builders, and row locators                                                                                                                                                                                                                           |
| `storage/` | `StorageBackend` and `StoreSession` contracts, OPFS (`opfs.ts`) and IndexedDB (`indexeddb.ts`) backends, backend selection and 0.x legacy refusal (`select.ts`), crash-safe extent space (`extents.ts`, `space.ts`, `extent-list.ts`), verified page cache (`page-cache.ts`), free-space map, in-memory backend (`memory-store.ts`), and simulated crash disk (`sim-disk.ts`)             |
| `keys/`    | Memcomparable equality and sort key encodings (`key-encoding.ts`, `structural-key.ts`)                                                                                                                                                                                                                                                                                                    |
| `format/`  | WAL frames and multipart commits, dual log-header and root slots, recovery scans and replay rules, request outcome ledger, manifest codecs, metadata reader, portable snapshot format (`snapshot.ts`), and FTS durable journal/postings codecs                                                                                                                                            |
| `page/`    | Column page codecs, page directory and zone-map statistics, streaming column-group writer, chunk reader, large-value limits, and predicate pushdown on encoded pages                                                                                                                                                                                                                      |
| `spill/`   | Scratch extent space and batching for external sorts, joins, aggregates, windows, and snapshots                                                                                                                                                                                                                                                                                           |
| `memory/`  | Central `Governor`: FIFO/tier admission, native credit groups, progress reserve loans, holder-growth liveness checks, and memory stats (see [`memory/README.md`](./memory/README.md))                                                                                                                                                                                                     |
| `ir/`      | Physical operator IR (`ir.ts`), scalar function and operator table (`functions.ts`), table rules (`rules.ts`), JSONPath parser, and executor cost constants (`costs.ts`)                                                                                                                                                                                                                  |
| `access/`  | Storage access contracts implemented by `write/` and consumed by `exec/`, `lower/`, `live/`, and `owner/` (snapshots, catalog, index probes/ranges, `modify`, transactions, sequences, change feed)                                                                                                                                                                                       |
| `write/`   | Durable write path: catalog and DDL, memtables, transactions and undo log, constraint/trigger/FK enforcement, WAL group commit, background flushes and index-run merges, log recycling, compaction (`compact.ts`), online `checkIntegrity()` and `reindex()`, recovery, and portable snapshot export/load                                                                                 |
| `exec/`    | Vectorized query executor: push pipeline, table/memory/encoded scans, index fetches, expression kernels (`kernels/`), hash/range/nearest/OR joins, hybrid/spilling aggregation (`agg/`), external and top-N sorts, windows, recursive CTEs, FTS execution, batch CRUD input, and DML/MERGE/TRUNCATE writers                                                                               |
| `lower/`   | SQL frontend bridge (`create.ts`, `lowerer.ts`): binds and lowers `CompiledStatement`/`CompiledQuery` from `engine/query.ts` and `engine/optimizer.ts` into `ir/` plans, applying filter pushdown, join ordering, access paths, index-ordered paging, key-end lookups, DDL, migrations, and triggers                                                                                      |
| `live/`    | Reactive live-query runtime, order and turns of runs, rekey continuity, and receiving store state (see [`live/README.md`](./live/README.md))                                                                                                                                                                                                                                              |
| `owner/`   | Client/owner wire protocol, SharedWorker broker (`broker.ts`), Web Locks election and step-down (`election.ts`, `connector.ts`, `host.ts`; see [`owner/webkit-sharedworker.md`](./owner/webkit-sharedworker.md)), composed engine (`compose.ts`, `server.ts`, `client.ts`), public `MinnowDatabase`/`MinnowDatabaseClient` facades, `typedTable()`, and package entry points (`entries/`) |
| `testing/` | Differential adapters, PGlite and storage harnesses, generated property tests, and invariant suites (excluded from published npm tarballs)                                                                                                                                                                                                                                                |

## Dependency rules

Enforced by [`dependency-rules.test.ts`](./dependency-rules.test.ts):

1. **No reverse imports into `next/`.** Non-`next/` files under `packages/core/src/` never import from `next/`.
2. **Strict layer graph inside `next/`.** Each module may import only itself and the modules listed below (`.` denotes top-level files in `next/`):

| Module             | Allowed `next/` imports                                                                                                                                                       |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `.`, `hash`        | _(none)_                                                                                                                                                                      |
| `vector`           | `.`                                                                                                                                                                           |
| `storage`          | `.`, `hash`                                                                                                                                                                   |
| `spill`            | `hash`, `storage`                                                                                                                                                             |
| `memory`, `ir`     | `.`, `vector`                                                                                                                                                                 |
| `format`           | `.`, `hash`, `storage`, `memory`                                                                                                                                              |
| `keys`             | `.`, `hash`, `vector`, `memory`                                                                                                                                               |
| `access`           | `.`, `vector`, `keys`, `storage`, `format`, `memory`                                                                                                                          |
| `page`             | `.`, `hash`, `vector`, `keys`, `storage`, `format`, `memory`                                                                                                                  |
| `lower`            | `.`, `ir`, `vector`, `access`                                                                                                                                                 |
| `exec`             | `.`, `hash`, `vector`, `keys`, `ir`, `memory`, `spill`, `access`, `page`                                                                                                      |
| `write`            | `.`, `hash`, `vector`, `keys`, `storage`, `format`, `memory`, `access`, `page` _(plus `exec/pipeline.js` for cooperative yielding and `exec/errors.js` for `ExecutionError`)_ |
| `live`             | `.`, `access`, `memory`, `storage`, `owner` _(imports from `owner` must be `import type` only)_                                                                               |
| `owner`, `testing` | all modules                                                                                                                                                                   |

3. **Shared frontend leaves.** Non-bridge `next/` production modules (everything except `lower/`, `owner/`, and `testing/`) may import code outside `next/` only as `import type`, except for the neutral leaf modules (`date-value.js`, `minnow-error.js`, `display-names.js`, `numeric-input.js`, `numeric-math.js`, `like-escape.js`, `full-text/limits.js`, `full-text/semantics.js`, and `mint` only from `engine/minted-names.js`). Those leaves may depend only on each other and `block-format/unicode.js`.
4. **0.x data refusal.** Opening a database name or snapshot containing 0.x data refuses with `LegacyDataError` / `LegacySnapshotError` without mutating the 0.x store.

## Engine rules

Rules that more than one module depends on. Code comments and tests cite them by name.

### One writer at a time

`begin()` hands out the writer's turn in FIFO order, so transactions never conflict. Readers never
take it. A session's plain read-only query does not queue behind that session's own autocommit
write while the write waits for its turn. Everywhere else a session's requests keep their order:
inside a transaction, behind DDL or transaction control, and for a read that locks rows or calls a
volatile function such as `nextval`.

### Exactly-once

- Every commit runs once. A bounded ledger keeps the outcomes of each client's requests
  (`format/ledger.ts`), so a retry gets the first answer. A request whose outcome has expired is
  refused (`RequestExpiredError`), never run again.
- A statement inside an open transaction has an outcome for as long as its session lives, so a
  duplicate never runs twice.
- Everything else runs at least once: a standalone read, and a standalone `SELECT nextval(…)`.
- A client's statements are one sequence. Each is sent once and in issue order, also across a
  handshake and a reconnect. A session is lost only by a transaction that was open on the old
  connection. `owner/protocol.ts` holds the full contract.

### Sequences are not transactional

Values are reserved in blocks by their own log frames, so `nextval` waits for one flush of the log
and never for COMMIT. A rollback does not give a value back. A reopen skips the rest of a block, so
gaps are normal; a value is never handed out twice.

### Holder priority

Growth of work that already holds memory (`holdsCredit`) is served before new admissions, which hold
nothing. A holder would otherwise wait behind a request that only its own release can serve.
Priority changes the order, never the limits: an admission within the usable cap is served once the
finite holders ahead of it finish. Every statement ends, with its answer or with `53200`. Unflushed
rows count as memory the idle writer returns, so an idle writer must always find a flush for every
row it has frozen. Rows that no flush can take would make a statement wait for good. The rules in
full are in [`memory/README.md`](./memory/README.md).

### Bounded work

- **Long work yields.** All code that runs on the worker shares one task clock (`task.ts`) and yields
  after `YIELD_INTERVAL_MS` (0.5 ms). An operator never keeps a clock of its own, because several
  operators in one task would add up.
- **Signals.** A statement's abort signals are composed a bounded number of times, whatever its row
  count (`signals.ts`). A composite for each read costs more than a small read does.
- **Replay heap law.** What the replay of the log keeps without charging it to the governor stays
  small: at most 8 MiB, and at most 1 MiB for an index build over many small groups. It must not
  grow with the log. `testing/replay-heap.ts` measures live memory after full collections.
  `MINNOW_REPLAY_SITES=1` lists every charged allocation by the place that made it
  (`testing/replay-allocations.ts`).

### Predicates on encoded pages

- A one-column comparison with constants is compiled once for each chunk (`page/predicate.ts`) and
  tested on the encoded page. `compilePredicate` returns null for a type or operator it cannot push
  down, and the caller tests decoded values instead.
- Statistics skip a page only when they prove that no row matches. Statistics that are missing or of
  another shape never skip anything.
- The meaning is PostgreSQL's: NULL never matches, float NaN equals NaN and sorts above infinity, -0
  equals 0, decimals compare exactly, and text compares by bytes.

### Bulk writes

A statement that changes many rows pays its fixed costs once for each step, not once for each row.
`testing/bulk-write-work.test.ts` holds the counts.

- A DELETE of every row drops the storage instead of visiting the rows (`exec/modify-truncate.ts`).
  The rows are visited when something is owed for each one: `RETURNING`, a trigger, a foreign key that
  names the table, a full-text index, or a live query. They are also visited inside an explicit
  transaction, and below `CLEAR_TABLE_ROWS` (8,192) rows.
- Other deletes read only the columns of the table's indexes.
- UPDATE and DELETE take up to 2,048 rows in a step, bounded by bytes. A step whose read or whose
  write the cap refuses is done in halves, down to 256 rows. Once a write was refused, the statement
  keeps to the smaller size. A refused step has written nothing, so nothing is undone.
- Index keys go in as a sorted batch. A flush reads that order and sorts nothing. A refused batch
  adds nothing.
- An index build is an external sort (`write/index-build.ts`), so its memory does not grow with the
  index. Its runs are in no root until the table's next flush. The log holds only the catalog
  change, so an open that finds it builds the index again.

### Row triggers in batches

- The bodies of row triggers run for up to 2,048 rows at once when the definitions prove that nothing
  could tell the difference. Otherwise they run row by row, which is the reference. The header of
  `owner/trigger-batch-plan.ts` lists what may run in a batch and what may not.
- Row by row, the ordinary writer takes one row at a time and fires its triggers between the rows
  (`owner/row-trigger-hooks.ts`). A body that inserts values, or finds its rows by equality on an
  index, needs no query (`owner/body-rows.ts`). Nested triggers, and AFTER triggers whose rows do not
  fit in memory, need `owner/native-command.ts`, which takes several milliseconds a row.
- What a statement costs is its own, not one plan and one admission for each row.
- A batch never reports an error but refused memory. When anything else but a cancellation goes
  wrong, the statement is rolled back and run again row by row in the same transaction, and that run
  decides the result.
- Memory that cannot be had is no reason to run for minutes. In this order:
  1. What the writer keeps idle is reclaimed, before the statement or after a try that was refused.
  2. When other statements hold all the memory, the batches wait until they have what they keep from
     the start.
  3. When a batch's own memory was refused, the statement is tried again with a quarter of the rows
     in a batch, down to 128. Fewer would save nothing: a batch keeps 2 MiB whatever its size.
  4. A statement that had changed at most 1,024 rows (`ROW_BY_ROW_ROWS`; an update counts twice, and
     what triggers and actions write counts too) is run row by row, and ends with the refusal that
     led there once it changes more.
  5. Any other ends with the refusal. What fills the cap is mostly what every changed row keeps until
     the transaction ends, so row by row would meet the same refusal, minutes later.
- A statement that goes row by row for the shape of its triggers, or to find the error of its first
  bad row, has no such limit.
- A subquery that does not depend on the row (`initPlans`) runs in a batch as in any statement. Row by
  row, only the ordinary writer runs it, which serves no nested triggers: 0A000. A
  statement that only batches can run ends with what stopped them.
- A statement of a transaction first flushes the committed rows still in memory, when they hold an
  eighth of the cap (`flushCommittedRows`). Its own rows would share their memtable, which could then
  not leave memory before the transaction ends, and `COMMIT` would lack what they keep.

### Foreign-key actions in batches

- The actions of all changed parent rows run together at the end of the statement when each table they
  write is written through one foreign key only. A table that references itself goes row by row.
- As with triggers, a batch that meets a broken rule is undone. Where a trigger fires, the row by row run
  decides the error. Where none does, the ordinary writer finds it: it takes the rows many at a time, and
  half as many after each refusal, down to the row that is refused. So such a refusal costs about as
  much as the statement would, or up to ten times that where the rows go one at a time. When the memory
  for that is refused twice, the statement goes row by row for 1,024 changed rows at most, and ends with
  the rule that the batch met.
- The error names the rule that PostgreSQL meets first: the unique keys of all written rows, then row by
  row the foreign keys in the order they were made, of an `UPDATE` with the references its rows hold.
  What a turn's own writes call for waits behind every turn that waits already.
- One action may change what another one finds. The rows of such a statement go one at a time, but for
  parents that left (`#turn`).
- A `MERGE` deletes some parents and writes others. Where that order matters, both kinds take their turns
  in the order of the rows.
- Two orders are Minnow's own. The unique keys of one write are checked once it wrote all its rows. So a
  `CHECK` of a later row is named before a repeated key of an earlier row, among the statement's own rows
  and, by native commands, among the children of one parent row. And the native commands move the children
  of all rows together for a key without `ON UPDATE`.
- Unique keys hold when a statement ends, also those of children that follow a shifted key
  (`UPDATE p SET id = id + 1`), where each row of the child table, and of the tables that follow it, is
  written once: through one foreign key and by no trigger. Elsewhere a named `ON UPDATE` action goes
  parent by parent, and two children may not hold one key for a moment: `23505`, as in PostgreSQL.
- A deleted key that another row of the same statement takes keeps its children, whatever `CASCADE` or
  `SET NULL` say. Only `MERGE` can do that. PostgreSQL deletes or clears them.
- An `UPDATE` that leaves a reference as it was does not check it. PostgreSQL does if the same
  transaction wrote the row before, and only the native commands do so too. It shows where triggers
  update a child row again after its parent left: PostgreSQL then refuses the `DELETE` (`23503`).
- `NO ACTION` asks whether another row took the key. `RESTRICT` does not.

### FK action provenance

An omitted `ON UPDATE` is stored as `follow`, apart from an explicit `CASCADE` and from PostgreSQL's
default `NO ACTION`: the children follow the row to its new key. The catalog keeps which one was
written, because they differ when two rows swap keys, and because the inspector must show what the
schema said.

### Portable snapshots through the owner

- An export pins one committed view. It sends one acknowledged 1 MiB chunk at a time, and gathers
  small pieces into 512 KiB (`SNAPSHOT_GATHER_BYTES`).
- An import that cannot reopen the database beside its own memory makes the owner step down and
  release its lease. The connector then reconnects by itself, over whichever database is live.
- A successful import ends every old connection with `MINNOW_DATABASE_REPLACED`. After a failed one,
  clients reconnect to the unchanged database. A transfer never survives a reconnect.

### Import replaces the target

Publication is atomic. The import builds an unpublished copy, checks its footer and checksums, and
then writes the root. One function (`importAnswer` in `owner/snapshot-import-outcome.ts`) answers every failure, and
it first decides whether the import was published: from the store's acknowledgement, else from the
reopened store, else from the root slots.

- **Nothing published.** The old data stays. The caller gets its own abort reason when it cancelled,
  else `ImportNotPublishedError` when the store refused the publish. A bare storage error means that
  no publish was tried.
- **Published.** The import succeeds. If the reopen or the clean-up then fails, it rejects with
  `ImportPublishedError`, and a fresh open sees the new data.
- **Unknown.** When neither the store nor the slots can say, it rejects with
  `ImportOutcomeUnknownError`. Opening the database again shows which one is live.
