# Unreleased 1.0 rebuild notes

Internal development notes for the unexported 1.0 rebuild (`packages/core/src/next/`).
Public release notes live in `apps/site/content/docs/changelog.mdx`.

**Wired `SnapshotApi`, `readSnapshotSummary()`, `migrate()`, and `storageStats()` on `MinnowDatabaseClient` and `native-boot.ts`:** in the unexported 1.0 rebuild, `openNativeOwner()` and `startNativeOwnerHost()` (`owner/native-boot.ts`) now compose full `OwnerSnapshotOperations` sharing the single import-outcome decision helper (`owner/snapshot-import-outcome.ts`) with `owner/native.ts` (export, streaming spool + `loadSnapshot` replacement with offline `CHECK` validation and FTS reconstruction, root-slot publication checks, and clean reopen/cleanup across both durable persistent-scratch backends and `MemoryBackend`, where `MemorySnapshotScratch` allocates fixed 64 KiB pages charged to the governor with SQLSTATE `53200` refusal on cap exhaustion), `SnapshotConnection` (`owner/snapshot-connection.ts`) awaits `done` when an abandoned import iterator's `return()` runs before `reopen()` settles so mid-stream import refusals surface their true error (e.g., SQLSTATE `53200`) instead of `SnapshotHandleError`, and `MinnowDatabaseClient` (`owner/database-client.ts`) now implements `SnapshotApi` (`exportSnapshot()`, `exportSnapshotStream()`, `importSnapshot()`, `importSnapshotStream()` with `this.check()`, `AbortSignal`, and abandoned-stream cleanup on `close()`), `storageStats()`, and wire-serialized `migrate(definition, options?)` (via `AdminOp` `"migrate"` in `owner/protocol.ts`, `owner/server.ts`, and `owner/compose.ts`, deserializing via `engine/schema-wire.ts` on the owner with targeted literal-reference decoding so arbitrary column names like `$minnowLiteralRef` round-trip cleanly while keeping `/engine/` runtime code out of the thin-client bundle, preserving `Date`/`-0`/function backfills, composite PK/FKs, domains, checks, views, `allowDestructive`, `schemaOwnsDatabase`, `expectedVersion`, `AbortSignal`, and typed `PlanningError`/`MemoryAdmissionError` propagation). Added `readSnapshotSummary(bytes)` in `format/snapshot.ts` (re-exported from `owner/snapshot-api.ts`) to inspect 1.0 portable archive header, catalog opening, and footer metadata in O(1) without importing while refusing legacy 0.x archives (`LegacySnapshotError`) and corrupt/truncated framing (`SnapshotFormatError`). Released 0.x behavior and stored formats are unchanged.

**Added 1.0 lock-coordinated storage deletion helpers and completed `owner/entries/` barrel layer:** in the unexported 1.0 rebuild, `storage/opfs.ts`, `storage/indexeddb.ts`, and `storage/select.ts` now export `deleteOpfsDatabase(name, options?)`, `deleteIndexedDbDatabase(name, options?)`, and `deleteDatabase(name, platform?, options?)` (re-exported through `owner/entries/storage/{opfs,indexeddb,auto}.ts` and `owner/entries/worker/{opfs,indexeddb,auto}.ts`), validating store names with `InvalidStoreNameError` before platform access, coordinating via the database's exclusive host Web Lock (`minnow:<name>:host`, falling back to `globalThis.navigator?.locks` when a custom platform omits `navigator.locks`) and checking active storage fence and client liveness locks (`minnow-owner:<len>:<name>:`, `minnow-gate:...`, `minnow:<name>`, `minnow:<name>:client:`) up to `inUseTimeoutMs` so open stores are refused cleanly _before_ calling OPFS `removeEntry` or `indexedDB.deleteDatabase` (preventing queued browser deletes from wiping live stores later, and blocking concurrent openers mid-deletion; note that direct low-level `createIndexedDbBackend().acquire()` calls outside `OwnerHost` open the IDB connection during `inspect()` before acquiring the storage fence lock and must not race with deletion), deleting idempotently when absent, bounding any residual `onblocked` IndexedDB deletes with `AbortSignal` support, and strictly targeting only 1.0 namespaces (`minnow-core/<encoded>` and `minnow-core:<name>`) without touching the 0.x `minnowdb/` OPFS namespace or unprefixed 0.x IndexedDB databases. `owner/entries/client.ts` now exposes the full thin-client public surface (client connectors, `NativeLiveStore` & live types, columnar/result/SQL driver/snapshot/integrity/memory-stats types, D1/C1 temporal helpers, `MemoryAdmissionError`, `InvalidStoreNameError`, and all `owner/errors.ts` + `snapshot-errors.ts` classes including runtime `StoreConflictError` from `storage-errors.ts` without pulling `/next/storage/`), accompanied by new `owner/entries/index.ts` (root 1.0 barrel with `MinnowDatabase`, `NativeBootOptions`, `DEFAULT_MEMORY_LIMIT_BYTES`, and runtime `StoreConflictError`), `owner/entries/live.ts`, and `owner/entries/snapshots.ts`. Added unit, real `fake-indexeddb` lock-coordination, and bundle-isolation coverage in `testing/storage-delete-and-entries.test.ts`. Released 0.x behavior, public API snapshot, and stored formats are unchanged.

**Added 1.0 value-type compatibility prep in companion packages & terminal startup polish (`StoreConflictError` + immediate `giveUp`):** `@minnowdb/export` (`packages/export/src/index.ts`) and `@minnowdb/devtools` (`packages/devtools/src/values.ts`, `results/serialize.ts`) now serialize 1.0 `bigint` (including `> 2^53` as exact decimal/JSON integer tokens without `JSON.stringify` `TypeError`), `Uint8Array` (`BYTEA` as PostgreSQL `\x...` hex strings and `'\x...'::bytea` SQL literals), and nested arrays (recursively handling `bigint`/`Uint8Array` elements and cycle guards, with non-finite floats formatted cleanly in CSV arrays and rejected in NDJSON) across CSV, NDJSON, JSON, INSERT SQL, and value formatters with zero public `.d.ts` breaking changes; `@minnowdb/react` adds zero-dependency structural/runtime compatibility tests (`packages/react/src/native-live-compat.test.ts`) covering `useLiveQuery`, `useSuspenseLiveQuery`, and `useLiveSelector` against `next/`'s `NativeLiveStore<R>` shape; and in `packages/core/src/next/`, `StoreConflictError` is consolidated into `storage-errors.ts` (single class identity across `storage/select.ts`, `entries/storage/auto.ts`, and `owner/errors.ts` with no `Symbol.hasInstance` shim), registered in `ownerErrorRegistry` and `isTerminalStartupError`, while `OwnerConnector.start()` disarms `#unresponsiveTimer`, suppresses new-request `#activity()` respawns after terminal startup refusals (while still allowing reconnect on owner/broker announcements), and calls `this.#client.giveUp(error.message, error)` immediately so requests queued without awaiting `connector.start()`/`db.ready()` fail immediately with the refusal detail instead of waiting for `unresponsiveAfterMs`. Released 0.x API contracts and stored formats are unchanged.

**Fixed terminal owner-worker startup error propagation & added real-browser resiliency/integrity suite:** in the unexported 1.0 rebuild, `workerOwner()` (`owner/connector.ts`) previously replaced `minnow:failed` wire errors with a generic `Error("The owner worker could not start: ...")` and left the failed worker un-terminated, causing `OwnerConnector.start()` to retry non-retryable storage/format refusals (`LegacyDataError`, `StoreCorruptionError`, `LogCorruptionError`, `ManifestCorruptionError`, `DurableFormatError`) for the full discovery bound and wrap them in `OwnerUnreachableError`. `workerOwner()` now rehydrates `minnow:failed` errors through `fromWireError(..., ownerErrorRegistry)` and terminates failed startup workers while preserving graceful `minnow:stopped` drain for post-ready failures, and `OwnerConnector` fails fast on terminal startup errors without retrying or leaking the host lock while rethrowing the exact typed error. Added unit coverage (`testing/terminal-startup-refusal.test.ts`) and a real-browser OPFS + IndexedDB Playwright suite (`browser-tests/next-owner-resiliency-integrity.spec.ts`) verifying live multi-tab `checkIntegrity()` and default 128 MiB `memoryStats()`, flushed `NUMERIC(20,2) > 2^53` `DELETE`/`UPDATE` durability, oversized torn root-slot and log-header-padding self-healing, both-corrupt `StoreCorruptionError` refusal without mutation, oversized non-unique key invalidation + concurrent online multi-tab `reindex()` + PK `2BP01` refusal, and 0.x `LegacyDataError` refusal without mutation. Released 0.x behavior and stored formats are unchanged.

**Fixed untyped `ReadDeniedError` in write-path `readRows()` under concurrent read pressure:** in the unexported 1.0 rebuild, `TableWriterImpl.#update`, `TableWriterImpl.#delete`, and `StatementImpl.#backfill` (`write/transaction.ts`) previously called `readRows()` directly on `shared.budget` (`credits.rows`) with no headroom retry or typed memory-refusal mapping, so concurrent readers reclaiming idle writer forecasts or queueing in the governor could cause `UPDATE`, `DELETE`, or `CREATE INDEX` backfill over flushed `GroupSegment` rows to fail with an untyped `ReadDeniedError` (e.g., 277 B for a group root). `WritePathImpl.readWithBudget()` (`write/engine.ts`) and `StatementImpl.readWithBudget()`/`readRows()` (`write/transaction.ts`) now keep the uncontended fast path direct and, on `ReadDeniedError`/`PageBudgetError`/`ParseBudgetError`, acquire row-account headroom via `#headroom()` (`tryGrow`, arena-pool clear, and idle-forecast transfer) or bounded session-tier `governor.admitGroup()` carrying `StatementImpl.waitingHoldings()` and the statement's `AbortSignal`, protect acquired headroom with `holdRowsWhileWaiting` across retries, return extra unused credit on exit, respect `57014` cancellation, and surface genuine cap exhaustion as typed `MemoryAdmissionError` (SQLSTATE `53200`). `readColumns()` and `readRowRoots()` (`write/rows.ts`) also settle already-started segment reads before unwinding charges and memtable borrows if a later segment throws synchronously. Released 0.x behavior and stored formats are unchanged.

The unexported 1.0 rebuild wires end-to-end typed batch CRUD (`MinnowDatabaseClient.insert`/`upsert`/`update`/`delete`) through `ComposedSession.write()` (`owner/compose.ts`), `OwnerServer` (`owner/server.ts`, `owner/engine.ts`), and the IR `input` relation (`exec/batch-input.ts`, `exec/plan.ts`, `exec/executor.ts`), replacing the final unimplemented engine stub in `next/`: `BatchInputSource` streams wire-encoded columnar inputs (`bool`, `i32`, `f64`, `i64`, `utf8`, and `values` with NULL validity bitmaps across all SQL types including `> 2^53` `BIGINT`/`NUMERIC`, single-rounded `REAL` and hex floats via `floatParameter`, `BYTEA`, temporal, `UUID`, `JSON`/`JSONB`, `ENUM`, and `ARRAY`) in `BATCH_ROWS`- and byte-target-bounded batches, charging batch fixed, validity, varlen, and conversion buffers to its admitted operator grant and releasing each batch before the next (refusing with SQLSTATE `53200` under tight caps and `57014` on mid-flight cancel with `governor.usedBytes === 0`), and yielding cooperatively per R23; `ComposedSession.write()` validates wire payloads, routes `insert` (including `ignoreConflicts` -> `ON CONFLICT DO NOTHING`) and `upsert` through `Lowerer.lowerWrite()` and builds PK-joined `modify` plans for `update` and `delete` with full `RETURNING` (subset and `*`), defaults, stored generated columns, `CHECK`/`NOT NULL`/`UNIQUE`/FK constraints and actions, triggers, FTS indexes, explicit transactions/savepoints, read-only refusal (`25006`), catalog-change re-lowering on autocommit, and lock-free concurrent reads. Released 0.x behavior and stored formats are unchanged.

**Fixed `NUMERIC` special-value ordering bug:** in the unexported 1.0 rebuild, `compareDecimals()` (`exec/semantic.ts`) previously ignored `DecimalKey.special`, so `keysEqual()`, `markChanges()`, and compare-mode `compareRows()` (`exec/sort-keys.ts`) treated `NUMERIC` `NaN` as equal to `+Infinity` and `-Infinity` as equal to `0` across window peer ties (`RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST`, `RANGE`/`GROUPS` frames, `PARTITION BY`), checkpoint/spill fallbacks, and compare-mode sorts. `compareDecimals()` now enforces PostgreSQL's total order (`-Infinity < finite < +Infinity < NaN`, with `NaN = NaN` and `-0 = 0 = 0.00`), `writeJsonb()` encodes special `DecimalKey`s via `KeyWriter.decimalSpecial()`, and `exec/sort-keys.ts` short-circuits decimal specials without reading coefficients and checks dictionary validity in `resolveRow()`. Released 0.x behavior and stored formats are unchanged.

The unexported 1.0 rebuild pushes analytical query throughput closer to DuckDB-Wasm across bounded windows, grouped aggregations, hash joins, and encoded scans: `GroupedTopK` (`window-sort.ts`, `window-topk-plan.ts`, `window.ts`) now handles bounded `DENSE_RANK() <= k` and `decimal` `ORDER BY` keys (with uniform safe-scale fast paths, exact mixed-scale/special decimal comparison, and safe fallback on checkpointable windows); `GroupTable` and `AggregateOperator` (`agg/groups.ts`, `agg/aggregate.ts`) enable `dictionaryNative` under `HybridAggregate`, add fused 2-key `(dict, id)` / `(id, dict)` direct lookup (`TupleKeys.dictAndIds2`), direct-mapped `int32` fast mode with mid-batch fallback in `NumberKeys`, 4× intermediate hash growth and selection-aware `growthBytes` in `Int32Keys`, identity dictionary copy and unrolled short-string word compares in `ByteKeys`, and compact 64-slot initial capacities; `GroupTopN.offerDirect` specializes `(count, int32)` heap sift-down; `DecimalSumAccumulator` (`agg/states.ts`, `agg/page-decimal.ts`) skips unused grouped scratch on scalar reductions and uses unboxed `-0` float64 accumulators (normalized via `0 + (...)`) and 32-row validity words in `sumDec64For{8,16,32}Page`; `HashJoin` and `JoinTable` (`join.ts`, `join-table.ts`, `join-text-dict.ts`) add unique-first 1-bit `countOnly` direct bitsets (`rows >= 32`, promoting to `Int32Array` on duplicates), direct/words `float64` join probes, standalone chained-gather helpers (including `(i32, f64)`, `(i32, dict, f64)`, `(dict, f64, f64)` with `32,768`-row `BuildFastCol` flattening), a single `ArrayBuffer` scratch slab in `Shared`, and cached `DataView`s in `ProbeTextDict`; and `page/decode.ts`, `page/query-roots.ts`, `page/read-bounds.ts`, `page/reader.ts`, and `exec/table-scan.ts` add direct monomorphic `int32` delta decoders (`deltaInt32Const/8/16/32`), cached `MetadataReader` per `ExtentReader`, hoisted sizing options, hoisted `int64` BigInt bounds, and O(1) wide-table column lookup. Query results, memory-cap guarantees, spill/checkpoint contracts, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild closes the final two `NEXT_PARITY_GAPS` entries (`row-site-variable-expression` and `trigger-indexed-domain-preflight`), bringing `NEXT_PARITY_GAPS` to zero: `RowExpressionHost` (`exec/row-expr-host.ts`) adds a governed, memory-bounded, R23-cooperative host for variable-size scalar expressions (text/array `||`, output-function casts to `TEXT`, JSON/JSONB constructors, casts, and extractors) across `VALUES`, `ON CONFLICT DO UPDATE SET/WHERE`, `RETURNING`, `CHECK`, stored `GENERATED` columns, index lookup keys, join predicates/keys, and defaults — charging every variable output and scratch buffer through `arena.charge`, returning SQLSTATE `53200` on memory-cap exhaustion with zero governor leaks, and retiring buffers on error/abort/rollback (`UpsertWriter.#fetch` also grows/retries on `PageBudgetError` when an active wide row holds step room on the pool); and native trigger commands (`owner/native-command.ts`, `owner/native-rows.ts`, `write/primary-command.ts`, `write/transaction.ts`, `owner/body-host.ts`, `owner/command-checks.ts`, `owner/prefix-images.ts`, `owner/native-input.ts`, `exec/trigger-body.ts`) now support wide (`> 16` columns) and variable/decimal indexed domains (`TEXT`, `BYTEA`, `NUMERIC`, `ENUM`) with per-row bounded indexed-domain preflight (enforcing `IndexKeyLimitError` on unique indexes, cleanly invalidating oversized non-unique indexes mid-command with catalog-version continuity and rollback-retry if a compiled trigger body plan depends on an invalidated index, and falling back to bounded scan for invalidated FK child support indexes). Released 0.x behavior and stored formats are unchanged.

**Fixed P0 data/DML bug & added logical index verification / `reindex()`:** in the unexported 1.0 rebuild, `allocateData` (`vector/vector.ts`) now honors `int64Representation` for `layout === "decimal"` (`BigInt64Array` when `"int64"` is requested, matching `dataBytes`), and `readGroupRows` (`write/rows.ts`) allocates `int128` limbs and `specials` when gathering flushed `dec128` or special (`NaN`/`±Infinity`) decimal chunks, fixing `RangeError: A page with values beyond ±(2^53 − 1) needs an int64 target` on `DELETE`/`UPDATE`/`RETURNING` over flushed `NUMERIC` columns; `WritePath.checkIntegrity()` now performs O(N) bounded, governor-charged streaming logical verification of every valid index against live table rows by default (`verifyIndexes?: boolean`, catching missing, orphan, deleted-row, wrong-key, NULL-key, and out-of-order/duplicate entries in `corruptIndexes` and `issues`, honoring `AbortSignal` and R23 yielding, and rethrowing memory/resource refusals instead of misclassifying them as corruption), and `WritePath.reindex()` / `MinnowDatabaseClient.reindex()` rebuilds standalone secondary indexes in an atomic DDL write transaction (refusing primary-key, unique-constraint, and FK-support indexes with SQLSTATE `2BP01`, clearing `index.invalid`, and surviving reopen); `SpaceFailedError`, `StoreQuotaError`, `SpillQuotaError`, `StoreCorruptionError`, and `LegacyDataError` are consolidated into a zero-dependency leaf module (`storage-errors.ts`) re-exported by storage, spill, and `owner/errors.ts` with single class identity and no `Symbol.hasInstance` shims; and `native-boot.ts` exports `DEFAULT_MEMORY_LIMIT_BYTES` (128 MiB) as the reviewed default when `memoryLimitBytes` is omitted while strictly rejecting `null`, non-positive, non-finite, and non-integer values. Released 0.x behavior and stored formats are unchanged.

The unexported 1.0 rebuild accelerates encoded numeric page reductions and resident star/fact analytical queries across memory and stored segments: `EncodedTableScan` consumes cached dense stored ranges synchronously in-loop (preserving R23 task pacing and plain `TableScan` isolation) while `AggregateOperator.canConsumePages`/`consumePages` detect contiguous spans in O(1) via tagged dense views to dispatch direct `rows === null` 8-way unrolled `dec64` page sums; `TableScan.#fromMemory` strips redundant all-ones validity bitmaps from resident memory-segment batches without mutating lent vectors; `ByteKeys` adds a hash-free low-cardinality word-level matcher (`#flatSmall`, with a 2-key scalar-register fast path) and O(1) translated-dictionary short-circuit (`#translatedCount`), `TupleKeys` adds 2-key dictionary-native (`dictionaries2`) and fused 2-key direct/hashed paths, and `Int32Keys` runs single-pass direct lookup (`#assignDirectFast`) with mid-batch widen/hash fallback; `AggregateOperator` and `states.ts` fuse grouped `COUNT(*)+SUM(int32)` and `COUNT(*)+COUNT(col)` pairs and specialize `IDENTITY` loops; `HashJoin` and `JoinTable` add fused chain-walk + gather (`#emitChainedFast`), fused two-column build gather (`gatherBuildFastPair2I32F64`), governor-accounted contiguous `BuildFastCol` flattening (`<= 8,192` rows, shed under memory pressure), branchless duplicate linking in `#insertAll`, and word-level low-cardinality matching in `ProbeTextDict.gatherPairs`; and scalar kernels add an exact zero-BigInt `float64 -> NUMERIC` fast path (`floatToSafeDecimal`), lazy `#wideDirty` tracking in `NumericRound`, word-level flat varlen `=`/`<>` in `CompareNode`, and dense finite-nonzero loops in `FloatArithmetic`. Query results, memory-cap guarantees, spill/checkpoint contracts, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild completes portable snapshot scope by removing all five remaining `TODO(B6)` refusals in `write/snapshot-load.ts`: `validateSnapshotValue` now streams bounded closed-set `allowedValues` checks across part boundaries and refuses disallowed values before publication; managed tables and managed views round-trip intact through MCAT; triggers round-trip without firing during import and fire normally on subsequent SQL writes and reopens; `loadSnapshot` accepts a bounded `checkValidator` callback (automatically supplied by `owner/native.ts` via `owner/snapshot-check.ts` so `write/` never imports `lower/` or `exec/`) that evaluates every table's `CHECK` constraints under SQL three-valued logic before publication while low-level calls without a validator still refuse cleanly with `MINNOW_SNAPSHOT_SCOPE`; and `SnapshotFtsBuilder` reconstructs bounded native FTS postings/document/term trees and an `MFTJ1` checkpoint (`root.fts.checkpoint`) before publication (detaching every retained FTS term into a flat string inside `rowAccount` so V8 sliced strings never pin NFKC-expanded row buffers across blocks, and invalidating cleanly on oversized >16384-character values) using the owner-supplied `ftsRenderer` (or native text/enum/bool rendering when omitted). Released 0.x behavior and stored formats are unchanged.

**Fixed concurrency bug:** in the unexported 1.0 rebuild, `planIndexRange()` in `write/range-plan.ts` previously charged `memtable.published.runs` even when `!memtable.deltasDropped` (runs that `StreamingRangeCursor.#layers` never opens on a pinned snapshot because `releaseAll` waits behind `holdUntilOlderClose`) and opened every piece of a multi-piece continuation run (`RUN_SPLIT_BYTES`) concurrently in the merge heap, so a concurrent multi-piece flush or staging on wide or overflow index keys could grow `minimumBytes` after query admission and trigger a spurious `MemoryAdmissionError` (`StepLoans.borrow`). `StreamingRangeCursor` now steps through `continues: true` pieces of `memtable.published.runs` and `memtable.staged.runs` one active `RunRangeInput` per continuation chain at a time (closing each exhausted piece before opening the next, and deferring chain advancement past same-`(key, rowId)` duplicate/tombstone merging), and `planIndexRange()` mirrors `#layers` directly—charging published runs only when `deltasDropped` is true (else one 512 B delta input), skipping invisible staged runs (`visibleRowIdEnd(bound) <= firstRowId`), and reserving one continuation-chain slot for still-stageable uncommitted live or frozen memtables visible on statement views (`published === null && visibleRows(MAX_LSN) === 0`) so secondary-index minimums stay tight and monotonically non-increasing across concurrent live writes, flushes, staging, and `undoFreeze`. Added deterministic flush/staging/statement-view/live-write monotonicity unit tests (`write/range-plan-flush-race.test.ts`) and real-browser multi-tab OPFS and IndexedDB concurrency and mid-flight abrupt-crash + silent-termination failover stress tests (`browser-tests/next-owner-concurrency-stress.spec.ts`). Released 0.x behavior and stored formats are unchanged.

The unexported 1.0 rebuild closes the `json-parameter-document` and `union-all-phase-arm` SQL parity gaps: `jsonInputsBounded` (`exec/json-plan.ts`) now accepts bound parameter documents directly and through casts, `CASE`/`COALESCE`/`NULLIF`, `VALUES`, projections (including over joins and `WHERE`/`ON` predicates), and `UNION ALL`, while `exec/run.ts` and `exec/plan.ts` charge bound document parameter byte sizes into input-sized JSON workspaces and result-progress lanes before admission (refusing oversized parameters cleanly with SQLSTATE `53200` and supporting prepared statement re-execution across varying parameter sizes); `phaseRetainingParents` now permits `UNION ALL` ancestors and `UnionAllOperator` / `UnionAllCheckpoint` (`exec/set.ts`) tracks completed arms and checkpoints earlier arms across producer-phase cuts (closing unconsumed resume phases when a parent filter + `LIMIT` stops during replay) so text concatenation, JSON expansion, JSON aggregates, and hybrid aggregates run inside `UNION ALL` arms as well as `ROLLUP`, `CUBE`, and `GROUPING SETS` without replaying, dropping rows, or leaking spill bytes under `LIMIT`, `ORDER BY`, `GROUP BY`, joins, windows, or `INSERT`. Released 0.x behavior and stored formats are unchanged.

The unexported 1.0 rebuild improves storage corruption recovery, crash-orphan reclamation, and integrity/memory diagnostics: an oversized torn root slot (`> ROOT_SLOT_MAX_BYTES`) or a log-header slot with nonzero unchecksummed padding (bytes 52..512) is now treated as an invalid slot so OPFS, IndexedDB, and file-store opens fall back cleanly to an intact sibling slot while still refusing both-corrupt slots, unsupported future formats, and 0.x legacy stores without mutation; `openExtentSpace` isolates a damaged `previousRoot` extent-list when `currentRoot` is intact and falls back to an intact `previousRoot` when `currentRoot`'s extent-list is damaged only when `ReachableExtents.canRollback` confirms both roots share the same log incarnation (`log.salt`, `log.firstLsn`, `log.rootSequence`), identical FTS `staged`/`checkpoint` references, and no new table `staged` entries absent from `previousRoot`, and positive log-header evidence confirms `>= 1` valid log header with every valid header's `rootSequence <= previousRoot.sequence` (refusing rollback without truncating data after `loadSnapshot()`, `recycleLog()`/`resetLog()`, or staged bulk/FTS transactions; note FTS-indexed writes change FTS references and therefore refuse rather than rolling back); IndexedDB (`reclaimsInterior`) schedules bounded background `releaseData()` for startup-discovered interior crash-orphan gaps, including gaps beyond `BoundedFreeSpaceMap`'s 256 KiB arena; idle reopen automatically publishes to drop and reclaim uncommitted large-transaction staging left behind by a crash; and `checkIntegrity` and `memoryStats` are wired end-to-end through `WritePath`, `ComposedEngine.admin()`, and `MinnowDatabaseClient`. Released 0.x behavior and stored formats are unchanged.

**Fixed data bug:** in the unexported 1.0 rebuild, streaming window value functions (`LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`) over variable-width (`TEXT`/`BYTEA`) arguments could silently return NUL bytes (`\0...`), empty strings, or shifted rows when the 1 MiB spill pool filled under tight memory caps. `PartitionStream` previously gave its output store `#out` the full 1 MiB pool target, gave value gathers no byte cap, ignored zero-row refusals from `gather.append`/`gather.appendFrom` while still advancing `outRows`, and allocated `head`/`last` stores for functions that never read them while ignoring their `append` return values. `#out` and `#gathers` now each cap single-chunk varlen growth at 256 KiB (leaving pool headroom for decoded pages and value gathers), `flush()` asserts `gather.rows === outRows`, gather refusals flush accumulated rows or reset and borrow one pinned step via `Pool.pinStep()` + `io.need(...)` before retrying cleanly, and `head`/`last` are allocated only for `first_value`/`nth_value` and unbounded-following `last_value` with refusal handling. Separately, `plan.ts:pageReduction()` now opts scalar `SUM`/`AVG(NUMERIC)` into the prebuilt `dec64` encoded page-sum path (`AggregateOperator.consumePages` with zero `ColumnTarget.decode` calls on supported FOR/constant/delta pages, falling back cleanly on specials, mixed scales, and `dec128`/wide values). Query results, memory-cap guarantees, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild removes same-client read serialization on Session 0 and adds automatic owner self-healing after fatal quota or I/O failures: read-only `query()` calls on an idle session now execute concurrently via the read bypass rather than serializing FIFO behind the first read, while writes, DDL, and `BEGIN` still wait on prior bypassing reads and preserve strict read-your-own-writes and synchronous point-read fast paths; non-retry batch `write` requests (`insert`, `upsert`, `update`, `delete`) outside an active transaction are classified as `"dml"` so same-client reads run without waiting behind bulk writes; `OwnerServer`, `OwnerHost`, and `native-boot` now detect both foreground and background `WritePathFailedError` / `SpaceFailedError` failures (emitting a `maintenance` diagnostic on background flush/merge/recycle failures) and step down cleanly instead of wedging while holding locks, allowing clients to reconnect to a fresh owner, replay the WAL/ledger, and resume reads and writes (including `DELETE` after quota exhaustion); `ownerErrorRegistry` registers `WritePathFailedError`, `SpaceFailedError`, `StoreQuotaError`, `SpillQuotaError`, `StoreCorruptionError`, `LogCorruptionError`, `ManifestCorruptionError`, `DurableFormatError`, and `LegacyDataError` for typed wire rehydration while preserving thin-client bundle isolation; and `ScratchSpillService` no longer poisons `#failure` on `StoreQuotaError` / `SpillQuotaError`, reclaiming failed spill extents cleanly so subsequent spilling queries succeed. Released 0.x behavior and stored formats are unchanged.

The unexported 1.0 rebuild hardens multi-tab owner failover, hung-worker recovery, exactly-once DML retention, liveness ordering, and reconnection storms: a hosting page whose own owner worker stops answering silence probes now terminates that worker and releases its host lock immediately so a fresh owner can be elected instead of wedging all tabs; hung remote owner detection caps per-round silence backoff (`MAX_SILENCE_BACKOFF_MS`), limits rediscovery against a proven-silent owner to one short handshake probe (`DEAD_OWNER_HANDSHAKE_MS`), and deducts elapsed silence from the unresponsive grace window so hung-owner reads fail cleanly around 13–14 s instead of ~45.5 s; `callResult()` now marks SQL `execute()` statements (`queryOnly: false`) as mutations so `giveUp()` rejects in-flight DML with `OutcomeUnknownError` while retaining its ledger sequence; `ProtocolClient` now sends its actual `live` state and awaits `ensureLiveness()` before posting transaction-opening (`begin` / SQL `BEGIN`) and cursor-opening requests so a tab crashing right after `BEGIN` frees its writer slot immediately instead of stranding it for 30 s; and `OwnerConnector` tracks a broker registration epoch and races `#settleSkew()` against `registered` announcements so 3+ tab failover storms wake immediately without missing registrations during the 200 ms skew window. Released 0.x behavior and stored formats are unchanged.

The unexported 1.0 rebuild executes window functions and grouped numeric percentiles faster across resident analytical workloads: `PercentileOperator` now uses non-generator Floyd-Rivest / sentinel-guarded Hoare introselect with linear-scan upper-rank extraction, partitions `NaN`s before selection, skips redundant validity fills and count passes when an aggregate has no `NULL`s, and selects scalar non-null inputs in place; `GroupedTopK` adds a streaming per-partition threshold filter for non-checkpointable bounded `RANK() <= k` and `ROW_NUMBER() <= k` windows (`k <= 64`) that rejects losing rows before payload copy, coalesces small partitions into dense batches, and falls back to `GroupTopKOperator` under memory pressure; `GroupedRows` detects pre-ordered arrival keys to skip per-partition MSD radix buffers, widens single-pass partition scatter to 512 groups, and avoids subarray allocations when sorting byte partition keys; `floatAggregate` runs synchronous chunked loops for finite overflow-safe `SUM`/`AVG` frames (including uniform trailing moving windows and identity running frames) while preserving `-0`/`+0` and `WindowFloat` `Sxx` overflow semantics; and `Evaluator` keeps `#args` and direct fixed-width `LAG`/`LEAD` sources lazy in `#held` until spill, skips peer computation when unused, and reuses single-chunk partition stores across partitions. Query results, memory-cap guarantees, spill/checkpoint contracts, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild speeds up wide analytical scans, exports, selective queries, and columnar buffering: `TableScan` now includes first-batch text dictionary delta bytes when sizing owned dictionary exports (eliminating `ResultSink` fallback re-copies on wide tables), serves cached unfiltered dense batches synchronously without generator frames, coalesces sparse pushed-predicate matches across consecutive windows in the same group with tight-budget rewind fallback, and tracks large-value columns and page-release watermarks lazily; `page/decode.ts`, `page/select.ts`, `page/reader.ts`, and `page/group-read.ts` add monomorphic FOR/dictionary/scaledFloat decoders and selectors, O(1) safe-range `scaledFloat` and full-width dictionary header validation bypasses, lazy `ChunkReader` maps and synchronous cached `loadTogether`, and O(1) wide-table chunk lookup; `ColumnTarget` avoids closure and `Reflect.construct` overhead during owned and borrowed decodes; `ColumnStore` adds word-wise nullable range copies, selected and store-to-store decimal fast paths, dictionary varlen flattening, and partial-chunk tier upgrades; and `ProjectOperator` and `encodeIndexKey` add direct pass-through and literal/parameter fast paths. Query results, memory-cap guarantees, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild speeds up high-cardinality grouping, Top-N grouped aggregations, scalar `NUMERIC` sums, and `COUNT(DISTINCT)` workloads: `ByteKeys` and `ScalarByteDistinct` now use 5 B/slot tag-guarded open addressing with native little-endian arena reads and inlined XXH32; `Int32Keys` skips redundant `min`/`max` pre-scans when already hashing over a wide span and maintains a 0.5 load factor with 2× growth; `GroupTopN` extends direct zero-allocation ranking (`offerDirect`) and single-batch winner emission to C-collation `text`/`bytes`/`uuid` keys and `SUM(float64)` order keys; `HybridAggregateOperator` takes a synchronous headroom fast path (`HashWorkspace.tryPrepareSync`) when memory fits; `scalarHashMinimum` certifies scalar `SUM`/`AVG(numeric)` and `DecimalSumAccumulator` adds prebuilt `dec64` page-sum kernels (`page-decimal.ts`, ready for planner opt-in); and `DistinctSet` / `ScalarByteDistinct` batch mixed-input fallback misses into a single `GroupTable.assign` call per batch while draining and disabling decimal-suffix bitmaps when hit rates stay low. Query results, memory-cap guarantees, spill/checkpoint contracts, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild reduces per-query and point-lookup overhead across owner messaging, read-bounds sizing, and index range scans: buffered queries whose rows fit within one half-window coalesce into a single terminal `done` message, idle session-0 queries reuse cached wire column metadata across identical SQL texts at the same catalog version, `transferFor` clones tiny wide-table buffers while selectively transferring large ones, and `NativeResult` lazily initializes column views and stream dictionaries; warm `boundSource` sizing reuses cached group roots, directories, and non-gzip dictionaries synchronously under the same memory budget while `QueryRoots` tracks wanted columns in O(1); `RunRangeInput` retains up to 8 hot index run blocks per scan, binary-seeks bounded inline blocks, and skips fixed-width pages in a single directory peek via `RangeDirectory.skipFixedPages`; and `RangeCursor`, `Preparation`, `Run`, and `ReadTable` avoid redundant scheduling, capacity walks, and allocation overhead on uncontended hot paths. Query results, memory-cap guarantees, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild runs hash joins and three-dimension star joins faster across resident integer and text workloads: `JoinTable` now covers up to 36× sparse integer domains with direct addressing when memory permits, probes single-column `int32` and safe `int64` open-addressing tables directly from flat vectors without `KeyScratch` extraction, and inlines short raw-key comparisons; `HashJoin` now synthesizes bounded, charged dictionaries for low-cardinality resident build and pair-expanded probe text columns (avoiding repeated UTF-8 copies and letting downstream aggregations hash by dictionary ID), gathers non-null fixed-width columns directly without generic `ColumnStore` dispatch, reuses probe key vectors zero-copy on strict `LEFT`/`FULL` joins with a word-wise validity bitmap, and fuses single-column multiplicity inner joins; and star-join dictionary encoding and bucket replay use a dedicated single-column text interner and null-free fast paths. Query results, memory-cap guarantees, spill/checkpoint contracts, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild speeds up `DISTINCT` aggregates, text sorting, deep `OFFSET`/`LIMIT` sorts, and numeric Top-N sorting: grouped `DISTINCT` over `<prefix><decimal>` text keys now uses per-group decimal-suffix bitmaps alongside flat-varlen batch filtering and 4-byte aligned arena storage in `ScalarByteDistinct`; `ColumnarSortOperator` now handles C-collation `text`/`bytes` keys via O(D log D) dictionary ranking or 12-byte prefix MSD radix sort (`msdSort4`) with `[offset, offset + limit)` partial radix select and per-column batch row bounds; MSD/LSD radix passes and `SortKeyCompression` run non-generator inner loops and `PageWriter.encode` avoids redundant zero-fills and offset copies; and `FirstKeyThreshold` bootstraps numeric Top-N thresholds (`<= 1024`, non-`WITH TIES`) with an exact binary heap on batch 1 while adding a safe-`int64` filter fast path. Query results, memory-cap guarantees, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild executes analytical, lookup, sort, and window queries faster across both memory and stored segments: resident memtable reads now copy runs in bulk and compute non-null varlen hints in O(1); bound parameters and bare boolean filters now push down onto encoded column pages (keeping >64 KiB varlen parameters and out-of-line ordering comparisons on the budgeted decode path); index range fetches batch contiguous stored rows within a single page per column; top-N and partitioned `ROW_NUMBER`/`RANK` top-k operators compact earlier and filter dictionary partitions against numeric thresholds before key encoding; columnar LSD sorting now covers medium numeric sorts and deep `OFFSET`/`LIMIT` windows; late fetches batch sparse row picks and size ordinal-restore chunks to winner count; small result frames skip admitting oversized page dictionaries; and `BlobCache`, `ByteKeys`, `JoinTable`, `KeyWriter.escaped`, and read-bounds sizing avoid redundant scans and allocations. Query results, memory-cap guarantees, released 0.x behavior, and stored formats are unchanged.

The unexported 1.0 rebuild's batched writer now reserves memory for `DELETE` and `UPDATE` index changes, cascading deletes, and `ON CONFLICT` key checks before they start. A write can wait for another connection to release memory where it previously returned SQLSTATE 53200 even though the memory would become available. A step that cannot fit still returns 53200, and a refused or cancelled statement leaves its rows unchanged. When the writer cannot afford to record changed keys for a live query, that query resets instead. Key changes already recorded still use memory until the transaction ends and can bring a later write in that transaction up against the cap. Released 0.x behavior and the stored format are unchanged.

The unexported 1.0 rebuild now counts a write's own pending metadata request separately from work that could free memory while it holds the writer turn. At a 40 MiB cap, updating three 1.5 MB rows to 4 MiB each used to wait indefinitely and block other tabs' writes. With the batched writer changes above, that update now commits and lets other writes proceed. If metadata cannot fit beside the write's own retained memory, the write returns SQLSTATE 53200 and leaves the rows unchanged. A separate wait involving the statement's own spillable result memory is still known. Released 0.x behavior and the stored format are unchanged.

The unexported 1.0 rebuild loads `NUMERIC` values about twice as fast. It now reads a short decimal, or a number a client sends, straight into an exact integer, and applies the column's precision and scale without BigInt arithmetic when the coefficient is a safe integer. Twenty `NUMERIC(12,2)` columns of 50,000 rows load in about 1.0 s instead of 2.2 s. No stored format changes.

The unexported 1.0 rebuild validates `NUMERIC` and `DECIMAL` modifiers when it resolves a cast target or column type. Precision must be 1 to 1000 and scale −1000 to 1000. `NULL::numeric(1001)` and casts of invalid text to the same type now give SQLSTATE 22023, as PostgreSQL does. A modifier outside the signed 32-bit integer range, such as `numeric(2147483648)`, gives 22003. SQL accepts a negative scale, so `'150'::numeric(3,-2)` returns `200`; adding a column with that type and a constant default of `150` also fills old rows with `200`. A schema descriptor that specifies only precision now rounds to scale zero. Casts from `REAL` and `DOUBLE PRECISION` to `NUMERIC` round exact binary ties to even at six and fifteen significant digits respectively; `1234565::real::numeric` returns `1234560`. Applying a `NUMERIC` scale still rounds ties away from zero. Released 0.x behavior and stored formats are unchanged. Recreate unreleased 1.0 development stores that used a precision-only schema descriptor; their catalogs recorded a different scale.

The unexported 1.0 rebuild no longer fails to open a database on a busy machine when no other tab is using it. A page that starts its own database owner gave the whole open one 15-second deadline, including the owner worker's startup, which slows with CPU load; on a loaded machine the open failed with `OwnerUnreachableError` saying another tab owned the database, and each retry started the owner from the beginning. The 15-second deadline now covers finding an owner and waiting for one another tab is starting. Once a page starts its own owner, the owner reports its progress as it starts (the worker starting, storage acquired, the database opening, and while it opens, each log record recovery replays and each slice of work it does), and the open fails only when 15 seconds pass with no progress. A large database whose recovery takes minutes therefore opens; a startup that stops, for example waiting on storage that never answers, is stopped after 15 seconds with no progress and its locks released, as before. A startup that fails, for example on data the rebuild refuses, or an owner that starts and then stops before the page connects to it, counts against the 15 seconds, so the open fails within them with an error that names the cause instead of retrying. `OwnerUnreachableError` messages now start with "The database owner cannot be reached:" and say which case applies, instead of always naming another tab. A single step that cannot report progress and takes longer than 15 seconds, such as the owner worker's script starting to run on a heavily loaded machine, still fails the open. No stored-format change or migration is required; released 0.x behavior is unchanged.

The unexported 1.0 rebuild now writes the same rows with the same text encoding whenever the database has memory to spare. A text column could switch from dictionary pages to plain pages partway through a stored chunk when the writer's own memory allowance was short at that moment, even though the database had memory to spare. The next sort over that column then fell back to the general sorter, which needed about 1.8 times the memory in one benchmark, and grouping and `percentile_cont` lost their dictionary plan. The writer now takes free memory for the dictionary before it gives up. Under real memory pressure a column can still turn plain partway through, and sorts, grouping and percentile plans now keep their faster route over such a chunk. Results and released 0.x behavior are unchanged. No stored-format change or migration is required.

The unexported 1.0 rebuild no longer makes a second tab wait 15 seconds when it has no way to reach the tab that owns the database. Without a broker, such a tab queued for the owner's lock until the whole connection attempt timed out, then reported a generic `OwnerUnreachableError`. It now waits only as long as an owner takes to step down (at most 6 seconds) and says that no broker is configured. Its message starts "The database owner cannot be reached" and no longer claims another tab owns the database, because the owner holding the lock may be one this tab started that has not let go yet; the broker the other tabs need now ships as an internal entry. Separately, `query()` and `cursor()` are now guaranteed never to advance a sequence: the owner refuses `nextval()` in them with SQLSTATE 25006 when it runs, as PostgreSQL does in a read-only transaction. This breaks nothing that works today, because the native engine does not run `nextval()` or `currval()` in a `SELECT` yet, through `query()` or `execute()` (SQLSTATE 0A000); it fixes the rule before they arrive. A `query()` or `cursor()` outside any transaction whose answer is lost because the owner stopped responding now fails knowing it changed nothing (`effect: "none"`), and the error tells you to discard any rows it already returned. Inside a transaction such a read stays `effect: "unknown"`, because its error would roll the transaction back. A `query()` of a statement it refuses, such as `COMMIT`, `ROLLBACK` or `BEGIN`, is never treated as transaction control: when its answer is lost inside a transaction it reports `effect: "unknown"` (its refusal rolled the transaction back), and outside one it no longer reports a lost transaction. The owner protocol moves to version 12 (one 1.0 bump, shared with the owner-enforced request sequence change). Released 0.x behavior is unchanged, and there is no stored-format change.

The unexported 1.0 rebuild loads `NUMERIC` values about twice as fast. It now reads a short decimal, or a number a client sends, straight into an exact integer, and applies the column's precision and scale without BigInt arithmetic when the coefficient is a safe integer. Twenty `NUMERIC(12,2)` columns of 50,000 rows load in about 1.0 s instead of 2.2 s. Rounding, overflow errors, `NaN` and the infinities are unchanged. When a cast to a `NUMERIC` precision outside 1 to 1000, or a scale outside −1000 to 1000, reaches the executor's cast kernel, the kernel now refuses it with SQLSTATE 22023 and PostgreSQL's message; it used to fail with a JavaScript error or 22003. The SQL layer does not check these modifiers yet, so `NULL::numeric(1001)` still returns NULL where PostgreSQL refuses it. No stored format changes.

The unexported 1.0 rebuild no longer leaves a flush waiting for memory beside the writer's own unused memory. When a flush needed more memory while a commit's log write was still in flight, it waited for another connection to release memory, even once the commit had finished and the writer's own unused memory, with any free memory, covered what the flush needed, and forever if the other connection's memory was held for good. The flush now uses the writer's unused memory as soon as that memory and any free memory cover what it needs. Released 0.x behavior is unchanged, and there is no stored-format change.

The unexported 1.0 rebuild now sizes a wide `ORDER BY … LIMIT` query, and a sort or join above one, from the columns it fetches after sorting. Such a query could fail with "Missing result column" or "Missing join key source column", or reserve memory for the wrong column; the first failure could depend on a narrower query run earlier on the same database. Such a query, including an `INSERT … SELECT` over one, now uses the ordinary plan when the memory for the faster one would not be granted, instead of failing with SQLSTATE 53200. Released 0.x behavior and the stored format are unchanged.

The unexported 1.0 rebuild no longer refuses an `INSERT` part way with SQLSTATE 53200 when its index keys are long and another connection's read starts while it runs. The buffer that encodes a step's index keys and its foreign keys' keys grew outside the memory the step had asked for. Each step now asks for that buffer before it stores anything, and the buffer goes back to 4 KiB between statements. An `INSERT` whose keys need more memory than the cap leaves is now refused with 53200 before it stores anything, where it used to use that memory without counting it. For example, one row whose index key or foreign key ends with an 8 MiB text value after a `NULL` now needs about 18 MiB more memory than before, because its key is now counted. Released 0.x behavior is unchanged, and there is no stored-format change.

The unexported 1.0 rebuild can sort large numeric results directly when the trailing sort keys are already in order and packing the remaining key would build a large rank table. It still packs low-cardinality keys and uses the same fallback when the sort cannot fit in memory. Results and released 0.x behavior are unchanged. No stored-format change or migration is required.

The unexported 1.0 rebuild can skip hashing for strict equality on one `DOUBLE PRECISION` build key when the whole build is still in memory and every key is a non-null safe integer in a compact range. The join uses its usual hash table if certification fails or the lookup table and required join state cannot both fit in memory. Results and released 0.x behavior are unchanged. No stored-format change or migration is required.

The unexported 1.0 rebuild now answers a duplicate `SHOW` inside a transaction with its row. When the same `SHOW` statement reached the owner twice in an open transaction, the duplicate was replayed from the request ledger as a result with no rows. `SHOW` is now treated as a read there, like a query: it runs again and returns the setting. Released 0.x behavior is unchanged, and there is no stored-format change.

The unexported 1.0 rebuild no longer tells a duplicate `RETURNING` statement inside an open transaction that its write committed. When the same statement reached the owner twice in a transaction that was still open, the duplicate was answered `CommittedWithoutResultError`, which says the write committed, although a later `ROLLBACK` still undid it. It now gets the new `StatementWithoutResultError`, which says its returned rows were lost and that it takes effect only if the transaction commits. Released 0.x behavior is unchanged, and there is no stored-format change.

The unexported 1.0 rebuild now answers a write resent during a snapshot restore with exactly the outcome saved for its first send. A saved SQL write that reached the owner again while a restore was in progress, on a connection that had not yet run anything, was answered `CommittedWithoutResultError` even when it had no `RETURNING`, because that connection could not tell whether the statement returned rows. The saved outcome now records that, so a plain write gets its original command tag and counts as an already-committed result, a write that returned rows still gets `CommittedWithoutResultError`, and a write whose first send failed still gets `RecordedFailureError`. Two more cases of that refusal now match ordinary admission: a resend past the retry window gets `RequestExpiredError` instead of its saved outcome, and a duplicate that arrives while its original is still committing waits for it and gets its outcome, instead of `SnapshotHandleError`, which says that nothing took effect. Released 0.x behavior is unchanged. The stored-format change is the one described below for `RETURNING` writes; this change adds none.

The unexported 1.0 rebuild no longer answers a resent `RETURNING` write with an empty result when the write's column was renamed after it committed. A write such as `INSERT … RETURNING k` whose answer was lost, and that was then resent (after a reconnect, or delivered twice) once another connection had run `ALTER TABLE … RENAME COLUMN k TO j`, got a result with no rows, as if it had returned none. The owner decided whether the write returned rows by planning the resent text again, and the renamed column no longer planned. It now saves that fact with the write's outcome when it commits, so the resend gets `CommittedWithoutResultError` with the original counts, for SQL text and prepared statements alike. The outcome also keeps the statement's command tag: a resent write that no longer plans was reported with the tag `STATEMENT`, so its result's `command` was wrong and its `affectedRows` was `null`; it now reports its own tag, such as `INSERT`, and its row count. A write without `RETURNING` is still answered as already committed. **Stored format:** the commit log's request record and the checkpointed outcome each gain a flag byte and the command tag, so the development commit body moves to version 10, the manifest to 17, and the reader and writer to 14. Unreleased development formats are not supported predecessors, so a store written by an earlier development build is refused, not upgraded. Released 0.x behavior and stores are unchanged, and no migration is required.

The unexported 1.0 rebuild's protocol client no longer reports itself connected after the owner refused its handshake. When the owner refused a connection (another protocol version, or an owner stepping down) or stepped down before it greeted the client, `connect()` rejected with `ConnectionRefusedError`, but `connected` stayed `true` and the connection's port stayed open. A database built on that client then reported its status as ready and could try to resume over that connection instead of reconnecting. The refused connection is now closed and `connected` is `false`. The owner also ends the connection it refused, for every refusal: before, it kept one per refused handshake until it shut down, because the refused client no longer said goodbye on the port it had closed. No stored-format change or migration is required, and released 0.x behavior is unchanged.

The unexported 1.0 rebuild's owner now looks up a request's saved outcome before it refuses the request during a restore, or after the request was cancelled while waiting behind another one. A write that had already been saved, and then reached the owner a second time on the same connection without being marked as a resend, was answered "Database replacement is in progress" or "The request was cancelled before it took effect" (SQLSTATE 57014). Both answers say the write took no effect. It is now answered with its saved outcome. Minnow's own client never sends a request twice on one connection, so this changes behavior only for other clients of the worker protocol. No stored-format change or migration is required, and released 0.x behavior is unchanged.

The unexported 1.0 rebuild copies recently written rows out of memory faster when a query reads them. It checked for cancellation, a released snapshot and the time slice before every row it copied; it now copies up to 256 rows, or until the values reach 256 KiB, between checks. One larger value is copied whole on its own; the limits are on copying work, not elapsed time. Copying 2,048 rows took about half the time for floating-point, 64-bit integer and text columns, and 25% less for 128-bit decimals (Node, alternating pairs of fresh processes, 6 pairs). Cancellation, a released snapshot and the rows moving to storage are still noticed at the next check, before any more rows are copied. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer finishes closing a database while a cancelled statement is still reading. A statement cancelled while it was reading a large value, such as a live query closed during a re-run, a query cancelled by its caller, or any query or write running when the database closed, ended at once, but its read went on for a moment after it. A query's read kept the query's memory and the recently written rows it was reading: when the database closed in that moment, that memory stayed charged, about 4.4 MB in one test and 26 MB in another. Closing the database also did not wait for a running write's reads at all. A cancelled statement now counts as finished only after its reads have stopped and given everything back, and closing the database waits for that. Closing the database after a write failure (the storage device gone, for example) also finished before giving memory back: a query that read on the failed database left its result's memory charged, about 1 MB in one test and 4 MB in another. A query whose result was larger than its result window never answered at all after such a failure, and kept about 24 MB until its connection ended. It now answers with the write failure, and its memory is given back as it ends. Restoring a snapshot also waits for statements it cancelled to stop reading before it replaces the database. A restore that was still waiting, for such a read or for another connection's commit to be saved, when the database closed or the client restoring it closed, no longer leaves the database stuck: the restore waited for its own connection to finish, so closing the database never finished, and once the restoring client had closed every other client's request was refused with "Database replacement is in progress". The restore now ends with its connection. Two restores could also wait for each other forever, with the same result, when the first one's client closed while it waited and a second client then started a restore; a restore whose connection has ended now waits for nothing more. Such a restore could also stop a live subscription that a client opened while it waited for disconnected clients to clean up: the subscription received no more results, with no error. That restore now stops before it touches any live subscription. A restore that was cancelled or failed told a client connecting at that moment that the database had been replaced, and that client refused every request from then on; nothing was replaced, so that client is now greeted as the same database and its requests are served. After a restore that replaced the database, a client connecting at that moment is now greeted as the restored database and served; before, it was told the database had been replaced. A write that a client sent again after reconnecting while a restore was starting or running was refused with "Database replacement is in progress", which says the write took no effect, even when the first send had already been saved, so a client that retried it wrote it twice. A resend that waited behind another request of its session when the restore began, or that its caller cancelled while it waited there, was answered "The request was cancelled before it took effect" (SQLSTATE 57014) with the same result. Each is now answered with the outcome saved for the first send, or, when no outcome was saved, with `SessionLostError` saying its effect is unknown. A resent `BEGIN`, `COMMIT` or `ROLLBACK` with no saved outcome is answered effect unknown, not effect none, since its first send may still be running. A client that connected just as the database closed got no answer to its handshake until its connection attempt timed out; it is now refused at once, as a client connecting after the close is. One behavior changes: a statement inside a transaction that failed this way after a write failure now aborts its transaction, as any error inside a transaction does in PostgreSQL, whether or not the statement had already finished reading when the write failure reached it. The next statement fails with SQLSTATE 25P02 and `COMMIT` rolls the transaction back (its command tag is `ROLLBACK`); before, the transaction stayed open. Other results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

**Fixed data bug:** the unexported 1.0 rebuild let `DROP INDEX` remove the index of a `UNIQUE` constraint, and the constraint went with it. After `CREATE TABLE t (id int PRIMARY KEY, x int UNIQUE)`, `DROP INDEX t_x_key` succeeded, and the table then stored duplicate `x` values, also after a reopen. PostgreSQL refuses it with SQLSTATE 2BP01, "cannot drop index t_x_key because constraint t_x_key on table t requires it", and the rebuild now does the same, also for a primary key's index (`DROP INDEX t_pkey` was refused without a SQLSTATE). An index made with `CREATE UNIQUE INDEX` belongs to no constraint, and `DROP INDEX` removes it as before, unless another table's foreign key references it. It also no longer turns into a constraint's index when its table is altered: after an `ALTER TABLE … ADD COLUMN`, such an index on a foreign key's columns was taken to check that key, and `DROP INDEX` of it was then refused without a SQLSTATE, where PostgreSQL drops it. A table without a primary key still turns its first one-column `UNIQUE` constraint into its key, so that constraint's column is NOT NULL and `DROP INDEX` of its index gives 42704; that is a known gap. Released 0.x behavior is unchanged. No stored-format change or migration is required: an index already records what it is, and a unique index an earlier build of the rebuild made with `CREATE UNIQUE INDEX` is read as a constraint's.

The unexported 1.0 rebuild joins string constants continued across a line break, as PostgreSQL does. `'a'`, a newline and `'b'` is the one constant `'ab'`; it was refused with SQLSTATE 42601. Between the parts there may be any spaces, tabs, vertical tabs, form feeds and `--` comments, but at least one line feed or carriage return: on one line, or across a `/* … */` comment, they are still two constants and a syntax error. A continued part is read like the first part: in `E'\303'`, a newline and `'\251'`, the second part's escapes count, and the two bytes make `é` (it gave 22021). A `U&'…'` string continues the same way, also through an escape split across the parts, and a `UESCAPE` string is continued too. A later part cannot have its own prefix: `'a'`, a newline and `E'b'` is still refused, as in PostgreSQL. The rebuild's quick scans of a statement's text read a continued `E'…'` string the same way: `SELECT E'a'`, a newline and `'\'; COMMIT'` is one `SELECT`, which the client may send again after losing its connection (it was taken for a possible `COMMIT` and not resent), and a failed prepare of a `CREATE TABLE` whose continued default holds `) AS (` no longer takes a snapshot as if it were `CREATE TABLE … AS`. Released 0.x behavior is unchanged; no stored-format change or migration is required.

**Fixed data bug:** the unexported 1.0 rebuild could write the wrong text from a trigger. It saves the text of each statement in a trigger's body and compiles that text again, and when the statement ended with a `U&'…'` string and its `UESCAPE` clause, the saved text stopped before `UESCAPE`. The string was then read with the default `\` escape: a trigger running `UPDATE dst SET v = U&'!0041' UESCAPE '!'` wrote `!0041` where PostgreSQL writes `A`, and the write succeeded. The saved text now holds the whole clause, also when the string or its `UESCAPE` operand is continued across a line break, as in the entry above. A trigger created by an earlier build of the rebuild keeps the text it saved: drop it and create it again. Released 0.x behavior is unchanged, since 0.x reads no `U&'…'` strings; no stored-format change or migration is required.

The unexported 1.0 rebuild copies a text, bytes, JSON, enum or array value once less when it reopens a database and replays its recently written rows. Replay decoded each logged value into a fresh copy, then copied that into the table's memory; it now leaves out the fresh copy and copies the value into the table's memory straight from the log bytes it read. Reopening after many writes of wide rows takes less CPU: replaying 2,048 rows of 4 KiB text from the log took 4% less CPU when they were written in commits of 32 rows, and 7% less in commits of 8. As before, once replay moves on from a commit, nothing it stored keeps that commit's log bytes in memory. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

**Fixed data bug:** the unexported 1.0 rebuild could refuse to reopen after a commit it had acknowledged. When one transaction met a value too long for a non-unique index's key (such as 13,107 ASCII characters in a one-column text index), the rebuild marked the index invalid, as it does, and logged that; if the same transaction then dropped the index or its table, for example `BEGIN; CREATE INDEX iw ON t(w); DROP INDEX iw; COMMIT` over such a row, reopening from the log failed with `LogCorruptionError: Oversized nonunique key lacks logged invalidation` and the database could not be opened, though the commit had been acknowledged and its rows were readable before the close. A checkpoint before the close avoided it. Recovery now takes each index's logged invalidation as its proof, whether or not the index still exists when the commit ends. It still refuses a log in which a valid index met such a value and no invalidation of that same index follows before the index is dropped, unless a later truncate in the same transaction replaces the index's table (the log cannot tell that history from a legal one whose delete the truncate left out), and it now also refuses a log in which a later definition of a table describes its invalidated index as valid again, or in which an index built, or listed in a table's definition, takes the number of another table's index or of a dropped one; only a faulty writer makes any of these. Released 0.x behavior is unchanged; no stored-format change or migration is required: the log's bytes are the same, and a log the old reader refused opens now.

**Fixed data bug (also in earlier builds of the rebuild):** a transaction through the rebuild's internal write interface that deleted a row holding such a value, built an index on the table and then truncated the table was acknowledged, and reopening then failed the same way (or with `Logged unique key exceeds its catalog limit` for a unique index), even with a checkpoint before the transaction. The log leaves out the rows a truncate discards, so recovery rebuilt the index over rows the build never saw. Recovery now skips building an index over storage a later truncate in the same transaction replaces, and indexes the rows written after the truncate as usual. SQL `TRUNCATE` is not available in the rebuild yet. Released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild drops a column's own ordinary indexes and constraints with it, as PostgreSQL does. `ALTER TABLE … DROP COLUMN w` was refused with SQLSTATE 2BP01 whenever an index, a primary key, a `UNIQUE` constraint, a `CHECK` or a foreign key of the same table involved `w`, also one over several columns. These now go with the column; after it, their names are free again. Indexes and constraints on the other columns stay. A foreign key on other columns whose supporting index went with the column moves to another index the rebuild may use for it (see below), or gets a new one built from the table's rows. The drop is still refused with 2BP01 when something else needs the column: a view that reads it, a generated column computed from it, a full-text index on it, a foreign key on other columns, in this table or another, that references a key the column is part of, or a default or view that uses the sequence of a `serial` column being dropped.

The rebuild finds the rows that reference a parent row through an index on the foreign key's columns, and that index skips a row with a NULL in any column it holds. `CREATE TABLE` could choose a `UNIQUE (x, w)` with a nullable `w` for a foreign key on `x`, so deleting a referenced parent row succeeded and left the child row behind, where PostgreSQL refuses with 23503 or cascades. An index now serves a foreign key only when it starts with the key's columns and its other columns are `NOT NULL`, and only when it is the primary key's index or one the rebuild built for a foreign key; otherwise the rebuild builds one, and an index it built goes once no enforced key uses it (after a schema migration removed the key, it stayed until a `DROP INDEX` of its name). A user's index never serves one, because PostgreSQL lets `DROP INDEX` remove it whatever foreign keys the table has, and neither does a `UNIQUE` constraint's index. `DROP INDEX` of a primary key's index, or of an index a foreign key references, fails with 2BP01 as in PostgreSQL; it failed without a SQLSTATE. PostgreSQL builds no index for a foreign key, so the one the rebuild builds no longer takes a name: it was named `t_fk_fkey_idx`, which `CREATE INDEX` could not use and `DROP INDEX` refused without a SQLSTATE. Now `CREATE INDEX` of any name succeeds and `DROP INDEX t_fk_fkey_idx` is 42704, as in PostgreSQL. Opening a store now refuses a log in which an `ALTER TABLE` lists an index that no logged build made, lists one index twice, or leaves out an index that no logged drop removed, and one in which a `CREATE TABLE` lists one index twice. `@minnowdb/core/testing`: `InteractionPlanOptions` and `SimulationDriver` gain an optional `dropColumnTakesOwnObjects` flag, false by default, so existing plans and drivers are unchanged. Released 0.x behavior is unchanged; no stored-format change or migration is required.

**Fixed wrong answers:** the unexported 1.0 rebuild now reads escape strings as PostgreSQL does.

- In `E'…'`, octal and hex escapes make bytes, and the literal's bytes must form UTF-8. `E'\303\251'` and `E'\xC3\xA9'` are `é`; they were `Ã©`. Octal keeps the low byte: `E'\401'` is U+0001, where it was U+0101.
- A literal whose bytes are not UTF-8, such as `E'\xe9'` or `E'\377'`, is refused with SQLSTATE 22021. So is an escape that makes a zero byte (`E'\0'`, `E'\x00'`, `E'\400'`); these made a text value holding NUL.
- `\uXXXX` and `\UXXXXXXXX` make code points, and a UTF-16 surrogate pair makes one. `\U` was read as the letter U. A code point of 0 or past U+10FFFF, or a surrogate outside a pair, is refused with 42601. `E'\u0000'` made a NUL value, and a lone surrogate became U+FFFD. A `\u` or `\U` with too few hex digits is refused with 22025; it was read as the letter. `\v` is a vertical tab; it was the letter v.
- `U&'…'` strings are accepted, with an optional `UESCAPE` character, and PostgreSQL's errors (42601). `U&"…"` identifiers are still refused with 0A000.
- A zero byte in any parameter's text is refused with 22021, whatever the parameter's type, because PostgreSQL refuses it before it reads the type. A text parameter gave 22023.

Effect on objects stored by earlier development builds: views, CHECK constraints, expression defaults, generated columns and trigger bodies are stored as written and parsed again when used. One written with such escapes now reads with PostgreSQL's meaning, or is refused when used; a refused trigger body makes the statement that fires it fail. A literal default and an enum label were stored as the value they decoded to, and keep that value, even a default holding NUL. So a label created as `E'caf\303\251'` stays `cafÃ©`, and `E'caf\303\251'`, now `café`, no longer names it (22P02). Rows already written keep their values. Released 0.x behavior is unchanged; no stored-format change or migration is required.

The 1.0 rebuild keeps window spill and output buffers charged until pending reads and consumers finish, including on cancellation. The window then detaches its work buffers before returning their memory charge. Stored-format impact: none.

The unexported 1.0 rebuild now supports `SUM`, `AVG`, `MIN` and `MAX` of `NUMERIC` in window frames, including when a partition spills. These functions return `NUMERIC` without the input's precision and scale declaration. A finite `SUM` uses the largest scale of the values in the current frame, `AVG` uses PostgreSQL's numeric division scale, and `MIN` and `MAX` keep the scale of the chosen value. If the sum for a frame exceeds the range of `NUMERIC`, `SUM` and `AVG` both fail with SQLSTATE 22003 ("value overflows numeric format"), even if dividing by the count would bring the average back into range. A `LIMIT` that consumes window output directly can stop before an overflowing frame. An outer `ORDER BY` that needs a sort can still evaluate a later frame PostgreSQL would not need (`WINDOW_OUTER_ORDER_LIMIT_EAGER_OVERFLOW`). Released 0.x behavior is unchanged; no stored-format change or migration is required.

**Fixed data bug:** in the unexported 1.0 rebuild, a resident window whose `ROWS` frame end was more than 2^31 − 1 rows before the current row returned values for an empty frame: `sum(i) OVER (ORDER BY id ROWS BETWEEN 4294967296 PRECEDING AND 4294967296 PRECEDING)` gave a sum instead of NULL, for integer and float arguments too. Such a frame is now empty, as in PostgreSQL. A spilled window also no longer narrows its peer-group numbers to 32 bits, which made `DENSE_RANK` negative and could stop a `GROUPS` frame after 2^31 peer groups in one partition. Stored-format impact: none.

**Fixed data bug:** the unexported 1.0 rebuild could misalign a table's rows after refusing an `INSERT`. A row whose NUMERIC value's digits, without the decimal point, pass 2^127 − 1 (some 39-digit values, such as `1e39`, and every longer one, such as `1.000000000000000000000000000000000000001`; `1e38` is stored) was refused with an error that carried no SQLSTATE, but the row's columns before that value were already in memory. The next row inserted then read back with the refused row's leading columns: after `INSERT INTO t VALUES (2, 1e39, 'b')` failed, `INSERT INTO t VALUES (3, 3, 'c')` read back as `(2, 3, 'c')`, also through `WHERE id = 3`, and committed so. A memory refusal part way through a row did the same. A statement that inserts many rows and is refused part way kept the rows it had already put in memory in earlier blocks of 2,048 rows: they then showed up after the next statement, with no index entries (`WHERE id = 2010` found nothing, `WHERE id + 0 = 2010` found the refused row, and the same key could then be inserted a second time), and through `SAVEPOINT` and `ROLLBACK TO` they were committed and kept after a reopen. A refused statement now leaves no trace, wherever it is refused, and such a NUMERIC is refused with SQLSTATE 0A000 ("not supported"). PostgreSQL stores it; storing it is a known gap of the rebuild. NUMERIC arithmetic (`+`, `-`, `*`, `/`, `%`) now also checks NUMERIC's range, as `SUM` and `AVG` did: a result with more than 131,072 digits before the point fails with SQLSTATE 22003, "value overflows numeric format", as in PostgreSQL; it returned the longer value. `ALTER TABLE … ADD COLUMN … numeric DEFAULT 1e39` is refused with 0A000 as well: it was taken, after which reads of the table failed with no SQLSTATE until its rows were flushed, and every later row was refused, also after a reopen. Released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild keeps the names it makes for itself apart from every name SQL can write. It named the sources, columns and work tables it builds (the one-row source of a query with no `FROM`, a recursive query's work table, the hidden columns of a sort or a window, and others) with spellings a quoted identifier could also write, such as `"(dual)"`, `"(recursive r)"`, `"(window column 0)"` and `"(order 1)"`, and some of the names its optimizer makes started with a zero byte, which a quoted identifier could also hold. A user's name that matched one of them gave wrong answers. These wrong answers are fixed:

- A table named `"(dual)"` was read as the one-row source: `SELECT count(*) FROM "(dual)"` was 1 whatever the table held, a read of its columns failed with 42703, an `UPDATE`, a `DELETE`, a view over it and an `INSERT … SELECT` from it were refused, and a grouped read that named it failed with 42803.
- A correlated subquery reading such a table returned the outer value: `SELECT (SELECT o.z FROM "(dual)") FROM outer_t o` returned `o.z` where PostgreSQL raises 21000 for two rows, or returns NULL for none.
- A view named `"(dual)"` changed the meaning of every query with no `FROM`: `SELECT 7` returned a row per row of the view, `SELECT x` read the view's column, and dropping the view was refused with 2BP01 once any other view existed. A view named `"(window 1)"` replaced the result of an unrelated window query.
- A table named `"(recursive r)"`, read by the recursive step of a view's `WITH RECURSIVE r`, was taken for the work table, so the view recorded no dependency on it and `DROP TABLE` dropped it under the view instead of refusing with 2BP01. A view of that name made a plain recursive query fail with 0A000.
- An output column named `"(window column 0)"`, `"(window 1)"` or `"(order 1)"` captured the hidden column the rebuild made for a window or a sort: `SELECT x AS "(window column 0)", 10 + row_number() OVER (ORDER BY x) …` added 10 to `x`, and `SELECT x AS "(order 1)" FROM t ORDER BY y` sorted by `x`.
- `SELECT … FROM "(dual)" FOR UPDATE` in a `READ ONLY` transaction ran, where PostgreSQL refuses it with 25006.
- The optimizer named the outer table of a correlated subquery `corr_1`, `corr_2` and so on, and a query could read it by that name: `SELECT count(corr_1.*) FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.x)` counted rows, where PostgreSQL raises 42P01.
- Where two outputs share a name (`SELECT a AS c, b AS c`), the rebuild numbered the second `c_2`, and a query could read it by that name: `SELECT c_2 FROM (SELECT a AS c, b AS c, a + 100 AS c_2 FROM t) q` returned `b`, and `DELETE FROM t USING` such a subquery `WHERE q.c_2 = …` deleted the rows that `b` matched. A view or a `CREATE TABLE … AS … WITH NO DATA` over `SELECT *` of such a subquery kept a column `c_2`, where PostgreSQL refuses with 42701, and `SELECT DISTINCT ON` returned the second `c` as `c_2`.
- Where a `*` read two sources that share a column name (`SELECT * FROM t x, t y`), the rebuild kept the shared columns under the names `x.a` and `y.a`, and a query outside that `*` could read them by those names: `SELECT count(*) FROM (SELECT * FROM t x, t y) s WHERE x.a = 1` counted rows, and a view over it was stored, where PostgreSQL raises 42P01. The same held for a `WITH` query, `SELECT DISTINCT *`, and `x.*, y.*` over a `USING` or `NATURAL` join. Through a `*` over a `USING` or `NATURAL` join, such a column, and the numbered twin of a repeated output name, came back labelled `x.a` or `c_2`, also as the key of `to_json`, and a view over it was stored, where PostgreSQL labels them `a` and `c` and refuses the view with 42701.

Every name the rebuild makes for its own use now holds a zero byte, and the rebuild refuses a statement holding a zero byte anywhere, a quoted identifier included, with SQLSTATE 0A000 (PostgreSQL has no identifier holding one; its own answer is the protocol error 08P01, or 42601 for an escape in a `U&` identifier, which the rebuild does not read). It refuses a table, column or constraint name holding one in the schema DSL and its migrations the same way. Messages show such a name readably, as before. A hidden name starts and ends with one; the numbered twin of a repeated output name holds one between the name and its number, and is returned under its own name, as in PostgreSQL. What the parser makes is also told by its structure, never by a name: a `VALUES` list keeps its `VALUES` wording in a type error after an `ORDER BY`, `LIMIT` or `OFFSET`, as in PostgreSQL (a set operation of `VALUES` lists is named by its operator). The exported query-plan type `TableSource` (`@minnowdb/core/plan`) gains three optional fields that only the rebuild's parse sets: `noFrom`, `workTable`, and `values` on its `union`; they are additive, and nothing needs to change. Released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer refuses a statement that has a trigger in reach when it must check a foreign key against a table it does not write. Such a statement failed with "Invalid native command constraint scope", a `TypeError` with no SQLSTATE, and did nothing. These statements failed: a `DELETE` from a table that another table references with `ON DELETE NO ACTION` or `RESTRICT`, whether or not the deleted row was referenced, also from inside a trigger body or through a cascade; an `UPDATE` of a key that another table references with an explicit `ON UPDATE NO ACTION` or `RESTRICT`, with or without a trigger, and a cascade or `SET NULL` that changes such a key; an `INSERT` into, or an `UPDATE` of, a table with a trigger whose rows reference another table; and any statement whose trigger body, or the body of a trigger that body fires, did one of these. They now check the reference as PostgreSQL does: they run when it holds, and otherwise fail with SQLSTATE 23503, or 23001 for `RESTRICT`. Stored-format impact: none.

The unexported 1.0 rebuild ends a `--` comment at a carriage return as well as at a line feed, as PostgreSQL does. It ended one at a line feed only, so in text with old Mac line endings the comment swallowed the rest of the line: `SELECT 1 AS x WHERE 1 = 1 -- note` followed by a carriage return and `AND 1 = 2` returned a row, where PostgreSQL returns none. The same holds for the view, CHECK, generated-column and default texts the rebuild stores, for the client's check of whether a statement begins or ends a transaction, and for the memory the rebuild sets aside to prepare a trigger or a table's rules, which now counts the text after such a comment. The client's check also nests bracketed comments as the engine does: `/* a /* b */ COMMIT */ SELECT 1` was taken for a `COMMIT`, and so was the memory bound's count. Released 0.x behavior is unchanged: 0.x still ends a `--` comment at a line feed only, so the views, constraints, generated columns and triggers a 0.x database stored read as they did. No stored-format change or migration is required.

The unexported 1.0 rebuild reads a minus sign in front of a cast, and a number written with a trailing point, as PostgreSQL does. A cast binds before the minus: `-'1.5'::numeric` is −1.5 and `-$1::numeric` negates the parameter, where both failed with SQLSTATE 22P02 ("invalid input syntax for type integer"), and `-1.5::int` is −2. A minus keeps its operand's type, so `-c` of a `smallint` column is a `smallint` (−32768 negated is 22003) and of a `real` column a `real`. A minus keeps its operand's type beside a window function too: `-min(si) OVER ()::smallint` over −32768 is 22003 and `-sum(i) OVER ()::real` is a `real`. A minus in front of an untyped value (`-'1'`, `-$1`, `-NULL`) is now refused with 42725, as PostgreSQL refuses it; it was read as an integer, so write `-$1::integer` to negate a parameter. `COLLATE` binds below the minus: `-x COLLATE "C"` is `(-x) COLLATE "C"`. A `DEFAULT -$1` is refused with 42P02, "there is no parameter $1", as before. `5.` is the numeric 5, not 5.0, `1_000.` is 1000 instead of an error, also in a statement with a placeholder, and `5.e1` is 50. A limit stays: the rebuild evaluates a window function's argument on every row, where PostgreSQL evaluates only the rows it reads, so `lag(-si) OVER (ORDER BY id)` fails with 22003 when a row holds −32768, even where PostgreSQL never negates that row (it was an integer before; WINDOW_AND_DECORRELATED_ARGS_EVALUATED_EAGERLY). Stored `DEFAULT`, `CHECK`, generated-column, view and trigger texts are read with the new precedence when the rebuild opens them. The 0.x engine reads all of these as before; released 0.x behavior is unchanged; no stored-format change or migration is required.

When sorting rows for `ORDER BY … LIMIT`, the rebuild can also negate a `smallint` from a row it will not return. For example, if the first primary key has `si = 7` and a later one has `si = -32768`, `SELECT (-si)::integer FROM m ORDER BY id LIMIT 1` can now raise 22003 instead of returning −7. PostgreSQL can stop after the first key when it uses an ordered index scan; a plan that sorts all the rows can raise 22003 there too.

The same can happen in two places where PostgreSQL never evaluates the row, whatever plan it picks. The rebuild computes every column of a view for every row of the tables under it, before the outer query's `WHERE` and also for columns the query does not read. It also computes a grouped query's aggregates for every group before a `HAVING` condition on the grouping key drops a group. So with `CREATE VIEW v AS SELECT id, -si AS a, si AS c FROM m` and a row with `si = -32768`, `SELECT c FROM v WHERE id = 1` and `SELECT count(*) FROM v` now fail with 22003, and so does `SELECT id, sum(-si) FROM m GROUP BY id HAVING id < 2`. PostgreSQL returns rows for all three. The view's query written as a subquery in `FROM` or a plain `WITH` gives PostgreSQL's answer. These reads already failed this way for an `integer` or `bigint` column at its minimum, and for any expression that can fail, such as a division by zero (VIEW_AND_HAVING_EVALUATED_EAGERLY).

The unexported 1.0 rebuild's single-row `INSERT`s are back to their speed from before the cancellation-signal change in the next entry. That change made a write's memory growth build a combined cancellation signal once per statement, before checking whether the growth had to wait at all, and nearly every growth is served at once. They took about 5-9% more time and CPU than before it. The signal is now built only when the growth waits. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer stalls for seconds while some queries work under a small memory cap. Each read of recently written rows created a combined cancellation signal, and Node cleans those up with work that grows with the square of their number, as tasks of their own; how long that takes depends on the platform and the Node version. A `GROUP BY` over a million rows that spilled under a 24 MiB cap made about 400,000 of them and blocked everything else for 1.8–7 s at a time on Linux with Node 22, and for 2–6 s on a Mac; on Linux with Node 24 and 26 the cleanup itself is cheap. The same happened per row in statements with triggers and foreign keys: an `UPDATE` of 8,000 rows whose trigger inserts a row for each made about 336,000 of them, and an update of a referenced key made two per changed parent row. Reads, page reads, memory waits and each row's trigger and constraint work now use one shared signal for the statement, or link their cancellation for their own duration and release it when they end, also when they fail. Measured with the in-memory store on Linux x64, in alternating pairs of fresh processes against the code before this change. With Node 22.23 (3 pairs), that `UPDATE` ran in 18.5–21.1 s instead of 47 s or more, and its longest pause was 45–67 ms instead of 9.8–12.9 s; that `GROUP BY` ran in 88–96 s instead of 105 s or more, and its longest pause was 0.74–0.87 s instead of 1.8–7 s (what remains is garbage collection); a spilling `ORDER BY` and hash join over the same million rows ran 13% and 24% faster. With Node 24.23, the `UPDATE` ran 17% faster (19.1–19.6 s instead of 22.6–24.3 s, 4 pairs) and, in 6 pairs, the `GROUP BY` 7% faster (95% interval 2–11%), with the same longest pause, 0.7–1.0 s, on both. A spilling `ORDER BY` over rows just written, in a fresh process, ran 12% faster (7–17%); the hash join there, and both over the same rows once stored (run after the `GROUP BY`), were unchanged within noise. Those are different workloads, not an effect of what ran before: over rows just written each read made a combined signal, and the `ORDER BY` took 45 s before this change; over stored rows it takes about 5 s and made none. Cancellation no longer depends on what other listeners of a signal do: a listener that stops the abort event cannot keep a page read, a read of recently written rows, a memory wait, a lock wait, a trigger or foreign-key statement's work, or the client's cancel request from ending, and a statement cancelled in its preparation is rolled back. Code outside the engine that the engine hands a signal to gets one of its own, which the engine never listens on: a page reader and each of its reads, a live query's `decode`, each `readInto` call of a snapshot source (also when a retried import checks what it already read), a lock manager's request, and the Web Locks service's request for the connector's host watch. An injected page-reader factory gets a signal of its own for each reader it opens, so one reader's listener cannot hide another's cancellation; the readers of one stored group share an identity, so their reads still coalesce across columns, and each signal is released when its group's readers close. Four delivery gaps remain, as before this change. Three are being fixed separately, by the owner running each client's requests in the order the client made them and voiding one whose cancellation found nothing: a statement cancelled while its client reconnects can still run on the new connection; a statement issued from inside a getter on another one's `signal` option is stored after it; and a statement sent through the protocol client (`ProtocolClient`, the connection under the database client) whose signal aborts while that client copies it to the owner, from a getter on its parameters, can still commit (45 of 48 did on a connected client, 48 of 48 before the first connection). The fourth is being fixed separately too, in the database client (`MinnowDatabaseClient`): it copies a call's parameters before it numbers the call, so a statement issued from a getter on those parameters is numbered, and runs, first. A prepared statement released from a getter on another call's options no longer overtakes that call, which then failed because the statement no longer existed, and a client closed from such a getter now settles the call; before, it stayed pending. A rejection of a refused connection, of a request pending when the client closes, or of a write whose outcome became unknown when the client gave up on reaching the owner, no longer keeps the closed client in memory while you keep the error, and neither does a `signal` getter on a call's options that closes the client (these two also before this change). A read's pacing task keeps its own signal: cancelling the task alone ends the read with the task's reason. The built-in lock managers hand a lock's holder a loss signal the engine does not listen on directly; the engine follows it through a signal of its own and stops following it when it lets the lock go. A signal handed to a live query's `decode` and kept after it returns no longer cancels a later query with the live query's statement. A write path that was closed with writers queued for it, or that failed to open, a lease or lock let go while its provider keeps the loss signal alive, and a client whose connection was refused because its signal was already aborted are no longer kept in memory by those signals. The spilled output of a grouped query also checks between output batches whether its time slice is up. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer runs a client's requests out of order around its first connection. A request made after the client had started connecting, and before the database answered, was sent at once, ahead of requests made before the connection began: an `INSERT` issued before connecting and an `UPDATE` of that row issued while connecting ran as `UPDATE`, then `INSERT`, both reported success, and the row kept the `INSERT`'s value. The client now has one queue and one sender: every request goes out in the order it was made, once the database has answered and the requests made before it have gone, also a request made while another one's parameters are being sent, and across a reconnect. A transaction started while the client reconnects now runs; it was refused as if the old connection had lost it. A transaction cancelled before it was sent also ends at once with your reason; it left a request pending. Released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer commits a statement you cancelled when a listener of yours on the same signal stops the abort event. The client sent its cancel request from a listener on your signal, after the listeners added before it: an `INSERT` cancelled before the first connection to the database was later sent and committed, and an `UPDATE` cancelled while it ran committed all its rows and its trigger's rows. The client now follows your signal through a signal of its own, and hands it to the request it sends, after copying your parameters, so a statement cancelled before it is sent never runs (also one cancelled while the database client copied its parameters, by a getter of yours on them: it was sent and could commit), and one cancelled while it runs is rolled back. A transaction cancelled before the client first connects now ends at once with your reason; it waited for an owner that had never seen it. A cancellation that arrives after the commit still reports the commit. Released 0.x behavior is unchanged; no stored-format change or migration is required.

**Fixed data bug:** the unexported 1.0 rebuild could keep rows from a rolled-back transaction or statement. A write that paused to wait for something (memory, or a read that checks a unique key) and was rolled back during that pause went on afterwards as if nothing had happened. A transaction that wrote enough rows to start saving them early, and was rolled back while one of its inserts waited for memory, released its turn at once; that insert then added its rows. An insert rolled back while it read stored rows to check a unique key did the same, whether the whole transaction or only the statement was rolled back. The next transaction to commit to the same table, or the same transaction when only its statement was rolled back, committed those rows as its own: they survived, also after reopening and after a power loss. Rows it had already saved early also stayed recorded, and their space and memory were never freed. Every step of an insert, update, delete, foreign-key action or index build that resumes after such a pause now checks its statement first, and is refused when the statement has ended. Early-saved rows of a transaction that rolled back meanwhile are discarded. An update or delete rolled back while it read the rows it changes from storage did worse: it marked those rows' keys as removed before it noticed the rollback. After a rollback of only its statement, the transaction's commit kept those marks, so the rows stayed but looking them up by primary key no longer found them, and inserting the same key again was accepted: two rows with one key, also after reopening and after a power loss. After a rollback of the whole transaction, a later transaction could likewise insert one of those keys again, and the database then reported a corrupt unique index. Such an update or delete is now refused before it marks anything. This affected the rebuild's write path directly; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer stops accepting writes after a background flush of one table overlaps a write to another table whose index was just created. If an index was added to a table with `CREATE INDEX`, a later table's recently written rows were being saved, and in that moment a row reached the first table, the save failed with the internal error "A root must carry every table root it publishes". Every later write then failed the same way until the database was closed and reopened. A transaction refused for memory (SQLSTATE 53200) over such tables set this up often, but ordinary committed writes could too. Indexes declared with their table were not affected. Committed rows were never lost, a refused transaction's rows never appeared, and reopening recovered. The save now waits and tries again once the index it depends on is saved.

Two related cases are fixed with it. Both were on earlier builds of the rebuild too. In the first, an index was created on a table and the table was dropped while its rows were being saved. The save failed with "A root's table must carry every index its catalog has", and writes failed after it in the same way. In the second, a table was dropped while its saved rows were being combined in the background. The combined copy was recorded as in use although nothing referred to it, so its space was never freed. A test build's integrity check at open reported the database as corrupt ("The current root's extent list names the extent … which it does not reach"). Each background save or combine now checks the state it would record against everything the schema at that moment requires, and gives up, to try again later, when it does not fit. An index dropped while one of its parts was being combined is handled the same way: the combined part is not kept, and the parts it replaced are freed. That includes a combine that ended with nothing left (every row's entry was paired with its deletion); it freed its parts twice, and every later write failed until the database was reopened. A background save, combine or log recycle that still fails for an internal reason now reports a typed error (SQLSTATE XX000, "MINNOW_WRITE_PATH_INVARIANT", with the original error as its cause) instead of a bare `TypeError`, `RangeError` or other internal error. An error that already has a class (an SQLSTATE such as 53200, or a storage error's code) is reported as it is. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild runs statements with triggers faster over many rows. Each row's trigger work keeps track of what it reads and writes in a small directory, and only 8 of its pieces stayed in memory, so every updated row missed about 10 of them; 16 now stay. An `UPDATE` whose trigger updates another row for each of its rows ran 10–19% faster over 1,000 and 10,000 rows (medians of alternating runs), and no slower over 200. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer stops accepting writes when an index over long text values grows. A flush wrote each index's new entries as one run, whose directory of block boundaries holds each block's first key and is capped at 1 MiB: with 2 KB keys that was about 1,000 rows. Past it the flush failed with an internal error, the memory it was meant to free stayed full, and every later write, even of one short row, failed the same way, for good. A single statement of 5,000 rows with 1.2 KB index keys failed too. The rebuild now writes such a run in pieces, as its merges already did. No stored-format change or migration is required: the pieces carry the continuation marker merged runs already use.

The unexported 1.0 rebuild no longer lets two connections wait for each other's memory forever. When connection A had a transaction open that kept memory (rows it wrote and had not committed, or rows of a dropped table its read-only transaction still saw), and connection B's large read was waiting for that memory, A's next statement used to queue behind B and both waited forever. A's statements now go first, so A can finish and B is served after it. Two transactions that each keep memory the other needs no longer wait forever either: the one that asked last is refused with SQLSTATE 53200, and the other goes on. The one refused is a member of the knot, never a statement that only waits behind it (one that keeps nothing, or one that needs only the memory a refused transaction returns when it ends): that one keeps waiting and is served. A statement that keeps memory and starts waiting while the write path's background work waits is judged with the other statements that keep memory, as it is served; it was judged after them and could be refused although every statement would have been served. To keep that promise when the check cannot tell which memory account holds memory it counts, it counts that memory on both sides, so a statement may be refused earlier than it had to be; it is never left waiting. Memory several transactions' snapshots share is counted once, including for `EXPLAIN` and `describeCatalog` inside a read-only transaction; a statement can still be refused that serving waiting work in another order would have served. A waiting read is also no longer starved by a steady stream of writers: after a few writer turns, new writers wait while it is waiting, including when the read already holds memory for its plan; once the writers have stopped and the read still cannot be served, they go again. A cancelled `BEGIN` or a log recycle no longer leaves later writers waiting. A statement that needs none of the memory the waiting transactions keep is passed by them at most a few times: a new statement, and a large request of a transaction among many small ones, each go first after that. A `DROP TABLE` committed while memory was short no longer raised an unhandled error that left the dropped table's memory held; the table's state is now removed once a few hundred bytes are free. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer lets two read-only transactions wait forever for memory a table they both still see keeps. When another connection dropped a table both transactions were older than, its rows stayed in memory for them, and a large read in either transaction waited for memory that could only return once both had ended. Such a read is now refused with SQLSTATE 53200 at once, as a read that could never fit beside what its own transaction keeps always was. The memory check that decides this is also more exact. It refuses a statement only when the order in which waiting work is served (the write path's own background work first, then statements in arrival order) could not give it the memory once everything held for a while is released. It no longer counts against a statement memory another query holds for a while, background work that was just cancelled, memory two pieces of background work share, memory the write path keeps for its own lifetime, or memory a statement's snapshots keep, twice: snapshots that keep the same memory count it once, and memory only a finished statement's snapshot kept no longer counts once that statement goes on. Internal work that waits for memory while it holds some (a range scan inside a write, a native write's working memory, a migration's scan, opening the database, loading or importing a snapshot) now says what it keeps, and is refused with SQLSTATE 53200 at once when it could never fit beside it. Importing a snapshot into a database with little memory to spare could publish the snapshot and then wait forever while the database reopened, because the reopen did not count the import's own transfer memory; it now reopens or is refused at once. A cancelled import is answered from what the store holds, even when the store wrote the snapshot and then lost its reply: cancelled before the snapshot is published, the import ends with the caller's own cancellation reason and the old data stays; cancelled after it, the import succeeds when the database can reopen at once, and otherwise ends at once with SQLSTATE 53200, saying the snapshot was published (opening the database again shows it). A storage error is reported as itself only when the import failed before it tried to publish; when it tried and the store shows nothing was published, the import ends with `ImportNotPublishedError` (code `MINNOW_IMPORT_NOT_PUBLISHED`), whose `cause` is the storage error, and the old data stays. When the snapshot was published, a storage error during the reopen, or while cleaning up after the import, is the `cause` of that SQLSTATE 53200 refusal instead. A caller that cancelled gets its own cancellation reason whenever the old data stays, even when the reopen failed. The import marks the moment it asks the store to write the new database, and the moment the store confirms it, right at that write, so a failure in the bookkeeping just before or just after it is answered correctly. When the store lost its reply to the publish, one readable copy of the database's root that shows the new database is enough to tell. When neither copy can be read, the import ends with `ImportOutcomeUnknownError` (SQLSTATE 40003); its `cause` is the error that prevented the answer, and opening the database again shows which database is live. Reading the store to find out never goes past the memory cap, even when an interrupted publish left a damaged slot: the import sets aside room for the largest slot while its outcome is open, and an import into a database whose cap cannot hold that beside the import is refused before it starts, with SQLSTATE 53200. When a cancelled import cannot reopen the old database at once, the database's owner steps down: the next call on that connection fails with `OwnerUnreachableError` (code `MINNOW_OWNER_UNREACHABLE`), whose message says to reconnect, and reconnecting or opening the database again opens the old data. Every memory request a query makes while it plans is bounded the same way. Through the memory interface (no SQL statement holds such an account), a request could also wait forever for memory the write path kept in an account the request did not hold, when the request held another of the write path's accounts, with or without a reserve loan in it, or when memory moved into an account it held; it is now refused at once. A statement can still be refused that serving waiting work in another order would have served, and a statement that keeps a whole memory account another piece of work owns can be refused early (SQLSTATE 53200), because memory its snapshots keep inside that account counts again beside it. A statement is no longer refused in the order it is served in because memory several statements' snapshots share was counted for each: the engine's statements always report that memory by what holds it, so it counts once. A memory grant that two kinds of waiting work both name (the write path's background work and a waiting statement) is counted once. Checking many waiting statements again costs less: one whose report has not changed is not evaluated again. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer fails a transaction that stages more than 4,096 groups of recently written rows in one table. Such a transaction (in tests, an `INSERT … SELECT` of 35,000 rows with very small memtables; at default sizes, a transaction of tens of GiB or hundreds of millions of rows in one table) failed with "The extent-list sink refused a publication", caused by "Extent list: the publication releases extents the list does not name". When it committed first, its rows stayed readable and no data was lost, but the write path could not fold them, so every later write failed, also after reopening, with the same "The extent-list sink refused a publication", here caused by "Repeated, overlapping or descending private extent pair". Every stored file was valid throughout, and this build reopens such a database and folds the transaction. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild runs `INSERT … ON CONFLICT DO UPDATE` over many conflicting rows, and an `UPDATE` of columns outside every unique key, about a third faster. An update that assigns no column of a unique key no longer probes that key again: the row keeps its key, and a duplicate created earlier in the statement is still found when the statement ends. ON CONFLICT DO UPDATE reads each conflicting row once, in one step, reusing its buffers from row to row, and the update takes that row as its old version instead of reading it again. Over 131,073 conflicting rows the upsert went from about 7.8 s to about 5.2 s, and the `UPDATE` of the same rows from about 1.2 s to about 0.84 s (medians of five runs each, alternated on one machine). Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild's long-running work on Node now lets the database's waiting timers and messages run at each pause. Long work pauses about every 4 ms so other work can run, but on Node a pause that began inside a message or timer callback resumed before the timers and messages that had come due, so they could wait about twice as long as intended. A pause now always lets them run first. Each pause costs about 15 µs more on a quiet machine and more under load: a short sort (about 50 ms) measured about 2–3% slower on a loaded machine, while scans and aggregations were within noise. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild reports a comparison between types that cannot be compared with PostgreSQL's error. `SELECT v FROM t WHERE v = true` on an integer column, and the same mismatch in `IN`, `BETWEEN`, `IS DISTINCT FROM`, `ANY`/`ALL` over a subquery, an `IN` subquery, `CASE x WHEN` and `NULLIF`, now fails with SQLSTATE 42883, "operator does not exist: integer = boolean", instead of 42804; `NOT IN (subquery)` names `=`, as PostgreSQL does. `LIKE`, `ILIKE` and `SIMILAR TO` over a non-text operand are 42883 too ("integer ~~ unknown"), and so is any comparison of a `json` value, which has no comparison operator, refused before the statement runs instead of when it runs. An `IN` list whose items have no common type compares each item with the left side on its own, as PostgreSQL does, so `'1' IN (1, true)` is true and an item without an operator gives that pair's 42883. A list of constants only (literals and parameters) is compared in their common type without a length: `v IN ('abcd', 'xyz')` over a `varchar(3)` column compares `'abcd'` whole, as PostgreSQL does. A list that holds a column is still compared in the list's common type, as before; PostgreSQL compares such an item with the left side on its own, so `n IN (g, f)` over a `numeric`, a `bigint` and a `double precision` column can match a row PostgreSQL does not (9007199254740993 beside 9007199254740992). That gap is known and tracked. PostgreSQL's 42804 is kept where it applies: mismatched `UNION` columns and `CASE` results, `x IS TRUE` (or `IS NOT FALSE` …) over a non-boolean ("argument of IS TRUE must be type boolean"), and `x = ANY (ARRAY[1, true])`, whose array items must have a common type ("ARRAY types integer and boolean cannot be matched"). The array is built first, as in PostgreSQL: its items take that common type (all untyped items make a text array), so `i = ANY (ARRAY['1', '2'])` on an integer column is 42883 ("integer = text"). An untyped item takes the array's type without the column's length or scale, so `'12345' = ANY (ARRAY[v, '12345'])` over a `varchar(3)` column finds its row, as in PostgreSQL. As in PostgreSQL, values of different type categories never share a common type in an `ARRAY`, a `UNION` or a `CASE` result (`time` beside `interval` is 42804), though `time = interval` still compares. Values of one category that neither converts to (`date` beside `time`, `uuid` beside `json`) are refused with 42846 ("could not convert type time without time zone to date"), as in PostgreSQL, and an `IN` list of them compares item by item. These messages name PostgreSQL's types (`character varying`, `time without time zone`). `x IS [NOT] DISTINCT FROM NULL` is `x IS [NOT] NULL`, with no operator needed, so it works for `json` too; `GREATEST` and `LEAST` of `json` values are refused with 42883 ("could not identify a comparison function for type json"). A parameter used with two different types in one expression is 42P08 ("inconsistent types deduced for parameter $1"), even where one type casts to the other (`n = ANY (ARRAY[$1, 1.5, ($1 + 1)])`), and in `COALESCE`, `GREATEST`, `LEAST`, `CASE` and `UNION` as well; a parameter compared with a `character` column takes that type (`$1 = ch`); `NULLIF($1, x)` gives the parameter the type of `x` (it was 42P08 beside a `character` column, and 42804 beside an `integer` or `numeric(5,2)` one); a parameter in a `UNION` or `VALUES` member takes the type of the column it is matched with (`SELECT $1 UNION SELECT 1.5`is numeric). Under`NOT`, these errors name the operator as written (`NOT (i = s)`is`integer = text`, not `integer <> text`), as PostgreSQL does. The exception is a condition the planner moves into a derived table, a CTE or an `EXISTS` subquery: its error names the complement (`integer <> text`), with the same SQLSTATE. Two different enum types, or `json`beside`jsonb`, in a `COALESCE`, `GREATEST`, `LEAST`, `CASE`, `UNION`or`VALUES`are refused with 42846 ("could not convert type jsonb to json"), as in PostgreSQL; messages say`VALUES`, `UNION`(not`UNION ALL`) and `COALESCE`as PostgreSQL does, and an untyped literal that is not valid`uuid`or integer input is refused before a later item's conversion error ("invalid input syntax for type integer"). One released 0.x behavior changes: the shared parser now writes`x NOT BETWEEN a AND b` as PostgreSQL does (`x < a OR x > b`) instead of `NOT (x BETWEEN a AND b)`. The rows are the same, but a select item `x NOT BETWEEN a AND b`no longer matches`GROUP BY NOT (x BETWEEN a AND b)`, or the reverse: such a query is now refused ("Selected column must appear in GROUP BY"), as PostgreSQL refuses it (42803); write both the same way. No stored-format change or migration is required.

The unexported 1.0 rebuild's sorts, top-N queries and window functions now pause while they send their output, even when the next step takes each part at once. Each part waited for the next step to be ready; when the next step was ready at once, the sort carried on without pausing, so the rest of its output went out in one block, and waiting timers and messages ran only after it. It now pauses once about 4 ms have passed, as everywhere else. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild takes a read-only transaction's snapshot at its first statement instead of at `BEGIN`, as PostgreSQL does. After `BEGIN READ ONLY`, a row another connection committed before the transaction's first `SELECT` was not seen; it now is, and every later statement of the transaction still sees exactly what the first one saw. Every statement takes the snapshot, as in PostgreSQL, even when it fails (an unknown column or table, mismatched types), is refused as a write, or is undone by `ROLLBACK TO`; after it, changing the isolation level with `SET TRANSACTION` is refused with SQLSTATE 25001, in a read-write transaction too. These never take it: `BEGIN`, `START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `SAVEPOINT`, `RELEASE`, `PREPARE TRANSACTION`, `SET`, `RESET`, `SHOW`, `LOCK`, `LISTEN`, `NOTIFY`, `UNLISTEN`, `FETCH`, `MOVE` and `CHECKPOINT`, and explaining a statement does not either. Preparing a statement takes it where PostgreSQL's `Parse` does: for a query, a data change other than `TRUNCATE`, `CREATE TABLE … AS`, `CREATE MATERIALIZED VIEW`, `EXPLAIN`, `DECLARE` and `CALL`. Two differences remain, both for statements that fail: PostgreSQL takes no snapshot for a syntax error or for several statements sent as one, while Minnow takes one unless the text starts with one of the statements above (`SELEC 1` takes it); and a failed prepare leaves Minnow's transaction open, where PostgreSQL's `Parse` aborts it. A live query's sessions still read one committed state together. `now()` is still the time the transaction began. Released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild runs `INSERT … ON CONFLICT DO UPDATE` over many conflicting rows about 1.8 times faster. It still arbitrates one proposed row at a time, but no longer builds a scan and reopens the stored metadata of each conflicting row: one reader per column stays open for the statement while consecutive rows come from the same group of recently written rows. Over 131,073 conflicting rows the statement took about 12.7 s and now takes about 7 s on the same machine (an `UPDATE` of the same rows takes about 1 s). The readers it keeps are counted in the statement's memory and released when it ends, fails or is cancelled. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild handles a key proposed twice in one `INSERT … ON CONFLICT` statement on an empty table as PostgreSQL does. With `DO UPDATE`, `INSERT INTO t VALUES (1, 1), (1, 2) ON CONFLICT (id) DO UPDATE …` failed with the internal error "Row 1 is not in this view" when `t` had no rows; it now fails with SQLSTATE 21000 and PostgreSQL's message, "ON CONFLICT DO UPDATE command cannot affect row a second time", as it already did when the table had rows (with a generic message before). With `DO NOTHING`, the same statement failed the same way and inserted nothing; it now keeps the first row. Results are unchanged otherwise; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer fails to open after a crash with an internal error (`MemtableMemoryError`, `ReadDeniedError`, `PageBudgetError` or a metadata budget error) when another holder is using memory or the cap is small. Opening replays what was written since the last flush from the log, rows, deletes, index builds and large transactions committed before their groups were folded, and it stays in memory until the open ends; replay stored it without asking for that memory. It now waits for the memory, and aborting the open's signal stops it while it does. When what it replays can never fit at the memory cap, the open is refused with SQLSTATE 53200 and a message saying how much memory the replay needs and how much the cap leaves for it; the data is intact, and opening with a larger cap replays every row. Replay asks for what it stores, not a multiple of it: a single large value is sized as the one arena it fills (a 14 MiB value was charged twice that, 28 MiB, for its arena), and replay now also asks for the copies it makes of what it reads from the log, which it held without asking (about three times a 15 MiB value): a logged commit's frames, their concatenation, its column blobs and its decoded columns (a text value's decoded values view its blob, which stays charged until its rows are stored), each dropped once it is no longer read, so one 9 MiB value replays at a 34 MiB cap and one 14 MiB value at 39 MiB; a small row after a full memtable is no longer charged a doubling of that memtable's last buffer (one byte after an 8 MiB value was refused at 28 MiB); index keys are sized as they are encoded instead of at twice their bytes (an index build over 4 KiB text keys asked for 56 MiB and now asks for 29.6 MiB; it peaks at 30.2 MiB, counting the owner's fixed memory); the buffer that encodes a step's keys and a step of several rows' new buffers are sized as they grow; rows written after an index build in the same unflushed log, which land in the memory the build filled, are charged for it (at a cap just too small for them the open failed with an internal `MemtableMemoryError` instead of 53200); index keys are sized by their columns' encoded widths, once per distinct key (an all-integer key over eight columns was refused up to a 28 MiB cap; it now opens at 24 MiB, the smallest cap that holds its peak); an index build over rows of one wide value retries the reads the page reader refuses instead of failing; a committed large transaction's staged groups each ask for their memory (beside another holder, roughly a thousand groups with twelve indexes failed with an internal `MemtableMemoryError`); deletes of rows that share an index key charge that key once (deletes of 2,048 rows sharing seven 8 KB keys asked for 24 MiB and used a quarter of one); a read retried after a refusal waits until every part of the refused read has returned its memory (an index build over wide rows was refused at caps that held it, beside another holder, counting the refused read twice); an index build reads one stored group at a time, each read with no more memory than it was given, so the memory a refusal names is no more than the replay needs (an index build over 2,048 one-row groups of wide rows failed with an internal `ReadDeniedError` beside another request for memory, and one over larger groups was refused at caps where it opened beside another holder); and an index build asks first for the memory of its new key buffer and of the deleted-row lists it reads (with more than about 5 MiB replayed before the build, beside another request for memory, the open failed with an internal `MemtableMemoryError` or `ReadDeniedError` at every cap). An index build replayed from the log reads only the columns it indexes, from stored groups and from rows still in memory, collects the row ids of one stored group at a time instead of the whole table's, asks for the column values it gathers at their full buffer sizes (a single integer key held 8,192 bytes and asked for 260), and keeps one stored group's details at a time (over 4,096 one-row groups it held 12.6 MB more than it asked for; now 0.2 MB). An index build over rows still in memory no longer makes a placeholder for every column it does not index, for every row (512 rows of 32 columns held 9.9 MB it never asked for), and asks for its working memory before it builds it. The page cache asks for 768 bytes for each entry beside its data, not 64, for as long as the entry lives, also while a reader holds it (a reader's hold gave that charge back, though the reader never asked for it). An index's ordered entries now share arrays of leaves, where each leaf was an array of its own that held 606 bytes and asked for 320 (an index build over 2,097,152 rows held 11.5 MB more than it asked for); asking for the 606 alone would have refused, at a 32 MiB cap, an `UPDATE` of all 8,192 rows of a table indexed on an integer and a 768-character text, which commits. An index's first leaf is alone (520 bytes), and each next shared array holds twice as many leaves, up to 16 (4,436 bytes, 278 a leaf), so a small table's index asks for 520 bytes, not 4,436. An array is asked for before the index counts its new leaf (a refused one left the index unable to take a later row, which then failed with an internal error), and an index whose last leaf is removed keeps none of its arrays. Replay walks a logged delete's index keys where it read them, instead of making an array for each key (a delete of 16,384 rows with eight indexes held 30.5 MB more than it asked for), and a memtable replay opens asks for its index structures' array headers (512 tables of four indexes held 9.2 MB more than they asked for; now 2.5 MB, the rest the memtables' own objects). An index build that returns rows for a few of a table's columns no longer makes a value for each of the others (at 1,024 columns, 646 KB it never asked for). The page cache, when it is full, makes room for a new page by dropping pages read only once, as it did on main (a page read ten times was read from storage ten times). When there is room at once, a replay step asks for a quick upper bound of what it stores, and a step that adds rows to the newest block of rows in memory first checks a coarser bound that reads none of its rows. A step is sized exactly when it must wait or be refused, so the amount a refusal names is unchanged, and when its quick bound is too large for the reason below. A committed large transaction's staged groups ask for the memory of their index structures' array headers as well as their elements (an empty one asked for 1,232 bytes and held 4,080; 1,000 groups with twelve indexes held about 39 MB more than they asked for). After an open that waited for memory beside another holder, the first flush could fail on that holder's memory and leave the database unable to flush or close cleanly (`close()` threw an untyped error with the memory still held); the flush now waits for that memory like other writes. An open cancelled while replay waits rejects with the signal's reason and returns all its memory. Replay keeps only what the log needs of the commit memory while it runs. Deleting rows now counts the memory of their delete marks until a flush folds them, in replay and in ordinary writes: rows already written to stored groups (a replay of a million deletes with no index kept 29.6 MB it never asked for) and rows still in memory (524,288 replayed deletes of such rows kept 14.9 MB it never asked for). The marks of each memtable and stored group live in a table sized for them, whose every resize is counted before it is made, 512 bytes for a table's first mark and about 21 to 43 bytes for each further one, and a partly pruned table keeps its capacity until it next grows (counted at 32 bytes in maps that had just grown, deletes of just over half of each of 32 stored groups kept 25.5 MB more than they asked for), and an idle database no longer leaves a request for its whole cap waiting on them. Replaying several large text values in one step asks for one resize of their buffer, not two (two 4 MiB values asked for 25.2 MB and used 16.8 MB, so the open was refused at caps up to 40 MiB), and over an indexed table a step's quick upper bound above 1 MiB is kept only when its index keys and the growth of the in-memory key lists they join each stay under 256 KiB; otherwise the step asks for its exact need (a delete of rows sharing wide keys asked for 25.5 MB and used 334 KB). An index's first leaf no longer has a directory or a leaf list of its own, 520 bytes instead of about 1 KB, so a transaction writing two rows out of order into each of 256 tables with four indexes commits at 24,064 KiB, as on main; the directory of an index with more leaves is now counted, and a refused leaf keeps nothing it allocated. A NULL placeholder for a column type with parameters, such as a VARCHAR length, no longer outlives the databases that use it (16,384 lengths kept 15 MB after they closed), and integer columns of one width share theirs (an index build over four rows of a table with 1,024 integer columns made one for each column, 596 KB it never asked for). A NULL logged before a large text value in one step no longer asks for a text buffer that is never made (a NULL then 8 MiB of text asked for 25.2 MB and peaked at 16.8 MB, refused up to a 40 MiB cap). The memory a writer keeps for its delete marks is no longer counted twice when the governor decides what fits beside it. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer fails to open a database with the internal error "Bounded commit-buffer minimum was exhausted" when the open has to wait for memory another holder is using. While it recovered, the write path gave up the memory reserved for its write-ahead log to fund other growth that was waiting, then had none left to start the log. That memory now stays reserved until recovery ends, so the open waits for the other holder and then opens. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer lets a `SELECT` inside a read-write transaction wait forever for memory. At a 32 MiB cap, after two 2.5 MB rows, `BEGIN; SELECT v FROM t WHERE id = 1` waited for memory that the write path keeps while a read-write transaction is open (recently written rows it cannot flush until the transaction ends). Such a read now counts that memory: it runs when it fits beside it, and is otherwise refused at once with SQLSTATE 53200, which aborts the transaction as any error does. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer refuses a wide `INSERT` or `UPDATE` part way for memory it had already been given. When such a statement waited for memory another connection held, and a second request queued behind it, the release that served the statement's wait could also serve that request, which then took back the memory the statement was about to use: the statement failed part way through with SQLSTATE 53200 ("write path memtable … 0 available") and rolled back, although it completes on its own. The memory a statement's write step is given now stays with it until the step has stored its rows, including the few hundred bytes each memtable it fills needs to roll back ("346 bytes, 0 available"); the request behind it is served once the statement has used it. When that memory runs out at a memtable boundary (including when the writer freezes a full memtable to make room for the statement's rows, which now waits for memory instead, after flushing whatever it did freeze and freezing more for as long as something is left to freeze), or when a statement's unique or foreign-key check at its end is refused memory for its read of the keys (including the check that a deleted parent row has no children, but not the rows an `ON DELETE CASCADE` or `SET NULL` then writes, which keep their own error), the statement now fails with SQLSTATE 53200 instead of an internal error, and rolls back. A statement refused beside memory held for good (the engine's own lifetime holdings) is told "needs memory held for good beside it", one that cannot be served beside what it keeps itself is told "needs memory its own statement keeps beside it", and one refused in a knot of statements waiting for each other's memory is told so, instead of a reason that named the wrong cause. A statement rolled back while its write waited for memory no longer takes the memory of the next statement's write, which was refused with SQLSTATE 53200 where it completes on its own. A statement waiting for memory that can no longer be served beside what its connection keeps is refused at once, instead of waiting until something unrelated woke it. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer hangs on a wide `UPDATE` or `INSERT` that waits for memory. At a 40 MiB cap, after `UPDATE t SET v = $1` with 2.5 MB values, `UPDATE t SET v = $1 WHERE id = 1` with a 4 MiB value never finished, and the page or process stopped responding: while the write waited for the memory its rows needed, the write path gave back the memory it already held for them, then asked for it again, without end. That memory now stays with the waiting write, which is written or refused with SQLSTATE 53200. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild sizes a cast to text from its type rather than from a general estimate, when the cast's value is part of a row it writes or returns: a number, date, time, timestamp, interval, boolean or UUID takes at most 128 bytes as text, an enum value its longest label, and a NUMERIC with a declared precision at most that many digits plus a sign, a point and a leading zero. A `string_agg` value larger than the memory admitted for it is now refused with SQLSTATE 53200 instead of failing with an untyped error, writing nothing. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild writes wider rows within the same memory cap, and no longer hangs or fails untyped in three memory situations. A write used to reserve about twice the memory its row stored and could not use memory the writer was holding idle, so at a 32 MiB cap a single 3 MiB row was refused with SQLSTATE 53200, and a 3 MB row next to another connection's 1 MB read was refused part way through. Rows are now charged what they store, from the writer's idle memory when nothing else is free: at a 32 MiB cap every single-row `INSERT` or `UPDATE` form we test is written up to 2.5 MiB, and plain `VALUES` rows up to 4.5 MiB. A multi-row `INSERT … SELECT` beside another connection's read is no longer refused part way through: it waits for the read and is then written. Five defects are fixed: a keyed `UPDATE … WHERE id = …` of a wide value failed with an untyped `RangeError`; a read could wait forever for memory that only its own snapshot was keeping (rows a flush had published while it waited, or the old version of the database it was reading); a statement could wait forever behind the writer's own background merge, which was itself waiting for that statement's memory; a large integer or decimal in a new table could use more memory than was reserved for it; and a rollback under memory pressure could fail part way. Each of these is now written, or refused with 53200 before it waits, and a rollback always completes. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer refuses a wide or computed row write with SQLSTATE 53200 ("result/progress needs …") part way through, below the memory cap. An `INSERT` or `UPDATE` whose row is wider than its parameters (`$1 || $1 || $1`), or any wide row written while another connection's read or a background flush held memory, ran out of the memory reserved for copying its row into the statement's spool; that reservation was sized from the parameters, not from the row. It is now sized from the row being written, column by column, including a row that mixes a table column with a computed value: such a statement waits for the other work and then writes, or, when the row can never fit, is refused before it starts. Reserving that copy up front costs memory, which the change above more than offsets: a 3 MiB row at a 32 MiB cap, which fit before only because memory happened to be free, is written. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer waits forever for memory that wide rows can never get, and no longer reports a write path memory refusal untyped. At a small memory cap, `INSERT INTO t SELECT 2, $1 || $1 || $1` with a 2 MiB parameter waited forever: its buffers needed more than could ever be free beside what the statement's own writer keeps while the statement runs. After two 2 MiB rows, `SELECT id, v FROM t ORDER BY id` also waited forever, for more memory than it needed. Both are now refused with SQLSTATE 53200 (`MINNOW_MEMORY_ADMISSION`) when they could never fit beside what the statement and its writer keep (before they wait, or as soon as the writer's own flush or merge ends), and a query never waits for more memory than it needs. A statement that fits once another statement, a snapshot or a background flush releases memory still waits for it and is served. Copying a wide value within a row (`UPDATE t SET b = a`) waited forever the same way at a small cap; it is now refused with 53200 too. A request could also wait forever for a few kilobytes the idle write path would have returned had it been asked again after it finished publishing; queued requests now ask again whenever the write path signals that it can return memory. `INSERT INTO t VALUES (2, $1)` with a 3.25 MiB parameter failed with the internal `MemtableMemoryError`; a write path memory refusal is now the same typed 53200, writing nothing (and with the change above that row is written). A refused statement writes nothing and the database stays usable. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer refuses reads of wide rows far below its memory cap. A read by key reserved about ten times the row it fetched: the row's buffers, then four more copies for its read step, then four more for its result. A small row stored beside a wide value was also sized as the wide one. Reading a 6 MiB value back now reserves about 21 MB instead of 65 MB, and a small row stored beside a 6 MiB value, which a 64 MiB cap refused, now reads. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

A read by key of rows that are still in memory in the unexported 1.0 rebuild now holds on to their memory chunk from the moment it is sized until it ends, when the rows lie in one chunk of 2,048 rows and the query reads the table only there. Before, it reserved room for the worst case of the chunk being written out first, which it never reads. Reading a small row stored beside a 6 MiB value at a 64 MiB cap now reserves about 4.6 MB instead of 30 MB. If the chunk is written out while the read runs, its memory is kept until the read ends. A table with a single segment is retained whole, as the earlier retry did. A read, of a stored key too, builds only the segment wrappers it reads, one at a time (a stored key read beside 64 stored groups built 130), and a read of mixed keys beside many stored groups asks what it did before (it had asked 16,640 bytes more beside 64 groups). A query that retains a one-segment table whole is now charged for what it keeps, which was not charged before: about 2.5 KB for a two-column table plus 8 bytes a column, counting the columns as stored, not as a later `ALTER TABLE` lists them, or about 4.8 KB once the table's memory has been written to a stored group. So such a read can need about 2.5 KB more memory than before (a query that reads 12 such tables, about 26 KB more), and within that much of the cap it is refused at once with SQLSTATE 53200 where it was served before. A read by key of a single row is priced by the columns the table stores too, so a table with many dropped columns no longer keeps more than it is charged. Retaining a key's chunk up front is opportunistic: a read retains it only when the memory for it is free at once, and otherwise reads as before, so it never makes a read wait (a read in a writing transaction waited for its first retention with 803 bytes free). A read sized over the cap is retried with its single-segment table retained whole, as before, and that retention waits its turn for memory like the rest of the read, so concurrent reads take turns and are each served (it had been refused at once while another read held the room: 4 of 32 one-row reads served at 3.58 MB, against 32 before). What a read retained goes when the part of the query that read it is done, unless a later part reads the same table again, so an aggregate no longer needs up to several MB more than before to finish (a 3 MiB unselected value in the chunk had cost 4.2 MB). A full scan no longer indexes every segment of the table a second time (2,048 groups made a map of 2,048 entries per scan). A query's preparation that waits for memory with nothing held now counts what its own transaction's writer holds, so it is refused with SQLSTATE 53200 instead of waiting forever for its own writer. A read that only an older snapshot's memory keeps from fitting is now told exactly what closing that snapshot frees: a flush of staged writes left out each staging pin (338 bytes), and a rollback of staged writes counted each staged memtable twice (894 bytes too many), so a query could wait on memory only it kept, or be refused where it fitted. An export no longer keeps each finished table's segment until its end. A long read-only transaction no longer keeps what its finished statements used: each query's runtime and parameters, each table view it opened, and each query's metadata cache stayed reachable until the transaction ended (80 reads with 512 KiB parameters kept 46 MB), and the metadata caches until the database closed. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer fails its write path under memory pressure when it publishes or flushes. With large rows and little memory left for metadata, a log recycle, flush, index merge, idle publish or full-text staging could make its new root durable and then fail to pin the state that names it, and a flush could fail to read an older group's deletion bitmap. Either way the write path stopped with "A commit or publish could not be made durable; close and reopen the database". Every acknowledged commit was still there after reopening. Publications now pay for what they do after their point of no return before they reach it, and a flush that cannot get memory for a bitmap waits and retries. A query that reads a deletion bitmap now pays for it from its own admitted memory instead of failing with an untyped read error. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer fails a write whose trigger body reads a large `NEW` or `OLD` value (around a MiB or more) with the internal error "Trigger binding workspace was not admitted" when other work holds most of the memory. The memory for the body's copy of those values is now reserved, together with the rest of the step, before the values are read: the write completes, waits for memory (and can be cancelled), or is refused with SQLSTATE 53200 when it needs more than the whole cap. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer fails a write whose trigger bodies run lookups with the internal error "Native query cache metadata must be admitted" when other work holds almost all memory; the write completes. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

`ORDER BY` with a column number (`ORDER BY 1`) now works after a set operation whose first member is itself a set operation, such as `SELECT k FROM a INTERSECT SELECT k FROM b UNION SELECT k FROM c ORDER BY 1` or `(SELECT … UNION SELECT …) EXCEPT SELECT … ORDER BY 1`. Both the released engine and the unexported 1.0 rebuild refused it with "ORDER BY ordinals cannot be used with SELECT \*". The number now names a column of the whole result, which takes its columns from the first query, as in PostgreSQL. Other results are unchanged; no stored-format change or migration is required.

The testing entry point's interaction-plan simulator reports one more reach state, `read-bypassed-queued-write`: a read on a connection answered while that connection's own write still waited for the writer turn. Code that switches exhaustively over `InteractionReachState` sees the new member; nothing else changes, and no stored-format change or migration is required.

The unexported 1.0 rebuild runs `UNION ALL`, which it refused before: each arm in order, with PostgreSQL's column type resolution, and a `LIMIT` above it stops at the arm that satisfies it. Queries with several grouping sets (`ROLLUP`, `CUBE`, `GROUPING SETS`), which lower to a `UNION ALL` of grouped aggregates, run as well. `UNION`, `INTERSECT`, `INTERSECT ALL` and `EXCEPT ALL` run too, on the hash-count operator `EXCEPT` already used. A text concatenation or other phase-evaluated expression inside a `UNION ALL` arm, or in the input of `ROLLUP`, `CUBE` or `GROUPING SETS`, is still refused with `0A000`. Results are unchanged where it ran; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild sizes a one-row read of recently written rows, such as a keyed lookup in a trigger body, from per-chunk summaries of those rows instead of visiting every recently written row. Before, each lookup cost time proportional to the rows written since the last flush, so a trigger statement over many rows slowed down with every row it wrote (about 77 ms per row at 1,000 rows); its cost per row is now flat. The summaries keep each 2,048-row chunk's largest and total value bytes and only grow, so a read's memory bound is never smaller than before; it can be larger when the widest values of different columns sit in different rows. Committing a large transaction (such as a trigger statement over many rows) no longer rereads its earlier changes for every change it logs, which made the commit's cost grow with the square of its changes. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The testing entry point (`@minnowdb/core/testing`) adds optional members to the interaction-plan simulator: a `SimulationDriver` may implement `listedGap(error)` to name a reviewed parity gap, and `InteractionRunResult` may report `gapsSkipped` (reads skipped as a listed gap) and `stoppedByGap` (a write refused as one, where the plan stopped). Existing drivers and results are unchanged; nothing breaks; no stored-format change or migration is required.

The unexported 1.0 rebuild sizes a point or range lookup that also sorts by its key (such as `WHERE id BETWEEN 500 AND 599 ORDER BY id`) over only the groups its keys name, instead of reading every group of the table to size the sort key; a 100-key range over 300,000 rows went from about 300 ms to 25 ms. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer fails `INSERT ... SELECT ... RETURNING`, `UPDATE ... RETURNING` or `DELETE ... RETURNING` whose input computes text with `||` with the internal error "Statement row rules already bound". Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer fails `INSERT ... SELECT`, `UPDATE` or `DELETE` whose input computes text with `||` (for example `INSERT INTO t SELECT g, 'x' || g::text FROM generate_series(1, 50) g`) with the internal error "Result budget retained buffers at handoff". Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild sizes a point or small range lookup on an index over only the groups its keys name, instead of every group of the table, except inside trigger bodies, which still size every group. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild sizes a primary-key `ORDER BY ... LIMIT ... OFFSET` window of up to 2048 rows over only the groups that window reads, instead of every group of the table. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild no longer waits for memory while a query holds memory for its preparation, such as a retained source of a small or recently written table. Such a query could wait forever behind another query that needed that memory. Preparation now takes its memory from one credit or not at all; when it would wait, it releases everything, waits for a larger credit, and prepares again. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild's inner joins skip gathering build-side columns that no consumer reads, when a projection or another inner join sits directly over the join and the join has no residual condition, including dictionary-encoded star joins. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild again sizes ordinary scans of small retained tables from their row count, as page-consuming scans already did, after a merge lost the change for ordinary scans. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild bounds the work of its short-key join dispatch and hashes short TEXT keys through an extraction-local view over the buffers it already holds. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild's streaming star join keeps each source's native read demand: it passes each prefix of the last dimension's matches through the ordinary aggregate before reading more input, so errors keep their PostgreSQL order. Results and errors are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild groups by a non-NULL text column in one loop per batch. Results and memory use are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild counts DISTINCT text values that share a short prefix and end in a canonical decimal number (such as account or order codes) with exact bitmaps instead of storing every value. Results are unchanged; released 0.x behavior is unchanged; no stored-format change or migration is required.

The unexported 1.0 rebuild computes eligible scalar aggregates (`COUNT(*)`, `COUNT(column)`,
`SUM`/`AVG` over INT and `SUM` over DOUBLE PRECISION, over plain columns of a table scan with no
residual filter) straight from encoded column pages instead of building row batches. Every other
query keeps its existing path unchanged. Results are unchanged; released 0.x behavior is unchanged;
no stored-format change or migration is required.

The Node SQL performance gate (`npm run benchmark:gate`) keys its regression thresholds by CPU
model as well as OS, architecture and Node major version, and refuses a host whose CPU model
has no calibrated profile instead of comparing it with another machine's thresholds. No package
code or stored format changes.

The private 1.0 owner enables qualified BEFORE/AFTER row triggers through the native writer,
with PostgreSQL trigger/FK ordering, original-target rekey-follow, cancellable funding and
statement-atomic rollback. Enclosing savepoints recover failed statements. The shipped
one-further-level cascade limit remains; a deeper matching trigger fails with 54001.
FOR EACH STATEMENT and transaction control inside bodies remain refused. Internal RI IDs
keep FK creation order across decimal widths. Compiled producer workspace is charged once
per input phase; informational references read only their actual key fields. Trigger
preparation charges every rule program and body plan, and the known copies the parser, optimizer
and lowering make of one source subtree (such as an explicit DEFAULT cell or a simple CASE
operand), before allocating them. Compile passes that were quadratic in a chain's length
(top-level name checks, correlated references, integer and datetime typing) are now linear for the
operator chains, nesting and lists the preparation scaling test lowers. Inner-join ordering no
longer allocates per candidate conjunct or rescans the whole conjunct pool at each step, so its
allocation is linear in the conjuncts; its greedy order still compares every remaining unit at
each step, which is quadratic CPU in the number of joined tables. It grows its reservation by doubling and never waits while holding
preparation; only a need above the memory cap is refused, with 53200. The released engine's
parse and compile give the same results; its bundles grow by about 1.5 KiB raw for the inert
copy hooks and the linear typing pass (main 1,182,025 raw / 354,678 gzip, OPFS
1,594,462 / 461,614, IndexedDB worker 1,590,462 / 459,029, worker plus client 574,475 gzip,
core tarball 1,029,643 bytes), and those caps rise once accordingly. A native statement funds
its statement-end work (the full-text publication step) in its last native step, beside the
root's bytes, so ending never waits while the root holds credit; the governor serves growth from an owner that holds credit it cannot release (a
native root's retained base, the writer inside a native step) before queued new admissions, so
such an owner never waits behind a request only its own release could serve; an admission that
could be served only by releasing an owner's lifetime holdings (including what the write engine
keeps until close: its cache slabs, permanent storage, the current state's resident metadata and
the change feed once used, and a live-query runtime while it is open)
is refused with 53200 at once instead of waiting, while a request that only an open snapshot's
release can serve waits for it; an idle writer flushes unflushed changes (inserted rows, deletions,
index updates) when another request needs their memory, and a statement or transaction ending or a
snapshot closing wakes requests waiting for that memory; that step is
reserved only when
a full-text index or pending full-text state exists. A trigger body's query sizes its batches
from what its root can afford beside the writer. These changes keep the qualified SQL histories
within 32 MiB. A native step no longer holds the writer's background-merge minimum (a native
step never merges; a merge admits its own credit when it runs), so at 32 MiB the generated
preparation bodies that used to be refused with 53200 now run. A native step also no longer
holds the writer's row minimum: it keeps the rows it is writing, its commit window, its live
commit buffers and its metadata step. A body is still refused with 53200 when its preparation
together with the writer's mandatory workspace (its funded row step, its commit window, any
running merge, its metadata headroom and the page cache's fixed slabs) exceeds the cap. The
memory governor now checks the rule that keeps this order free of deadlocks: growth from an owner
that holds memory it cannot release names a registered holder chain. The write engine is the only
writer chain. Exclusive owner work (startup, reopen, snapshot import) uses owner chains, and those
may not grow while a writing transaction is open. Anything else is an internal error (XX000),
raised before it waits. A query's ordered index scan now funds its cursor as part of the query's
own memory admission, so the cursor never waits for memory while the query holds its other
buffers; inside a write statement a cursor still waits as the writer's own growth.
Unqualified native roots retain typed 0A000
refusals. Public 0.x behavior, package entry points and stored formats are unchanged; no
migration is required.

The unexported 1.0 write path refuses a write batch longer than 65,536 rows with a typed error
(SQLSTATE 54000) before writing anything. It used to misread row positions past 65,536 and fail
with a false duplicate-key or "row affected twice" error. SQL statements and bulk inserts already
split their input into smaller batches and are unaffected.

The unexported 1.0 rebuild reserves wide sort merge workspace independently of source batch size, including encoded keys and the `WITH TIES` boundary row when a competing query forces a smaller source recipe.

The private 1.0 writer preserves exact BIGINT values when updating or deleting persisted
rows, including primary and unique keys and RETURNING results. Cached memory readers keep
the caller's full-width integer buffers after publication. Values across the signed 64-bit
range survive WAL replay and reopen. Released 0.x behavior is unchanged; no stored-format
change or migration is required.

The private 1.0 writer now reserves the complete extent-list page workspace before native
maintenance. A competing execution can keep its admitted memory after unused metadata credit
is reclaimed, without forcing maintenance to ask for more. Released 0.x behavior is unchanged;
no stored-format change or migration is required.
The writer may finish a prepaid publication before waiting for the next phase's memory;
published state keeps its owning charge, and provisional work must be fully settled first.

The private 1.0 executor sizes small ordered reads from a retained native input and bounded
read batches. A two-row INT/TEXT/NUMERIC query no longer reserves a maximum publication
workspace for its late fetch. A retained resident index delta keeps the fast cursor path,
and LIMIT one omits the unused physical-order restore. Narrow LIMITs still fund
full-batch physical fetch buffers, including the scan placeholder. Complete-source hint unions bound their
actual output, and sort retries respect the one-row scope of a progress loan. Complete query admission and oversized-value
accounting remain required. No stored-format change or migration is required; released 0.x
behavior is unchanged.

After recovery finishes, the private writer returns its unused WAL scan reservation
before accepting queries. Reopened databases keep their row workspace and live buffers
funded without blocking a query behind completed recovery work. Released 0.x behavior is
unchanged; no stored-format change or migration is required.

The private 1.0 writer admits complete phase requirements after returning unused forecasts.
Fitting queries can reclaim idle write credit, including after UPDATE and inside an existing
transaction. Active buffers, prepared rows and merge handoffs remain funded; private merge
I/O uses its prepaid budget. Pressure waits remain cancellable when no idle credit is available.
Phase settlement preserves outstanding progress loans while waking fitting queued queries.
Funded commit and merge steps keep their prepayment until their waiting continuations resume.
Released 0.x behavior is unchanged; no stored-format change or
migration is required.

The private 1.0 writer prepays all column-group buffers together and sizes TEXT buffers from
the actual input. Oversized working sets return SQLSTATE `53200` before queueing; optional
dictionary headroom is prepaid when free credit is available, with a plain fallback under
pressure. Serialized directories and distinct sketches
are charged until storage consumes them. Released 0.x behavior is unchanged; no stored-format
change or migration is required.

The private 1.0 writer retries temporary memory pressure while capturing an extent
publication before entering an external observer. Failures from the observer itself remain
fatal. No stored-format change or migration is required; released 0.x behavior is unchanged.

The private 1.0 storage writer keeps space statistics exact while aborting a write,
including when releasing part of its reserved space fails. Idle maintenance can read
those statistics without a reservation error. Released 0.x behavior is unchanged;
no stored-format change or migration is required.

The private 1.0 core uses one UTF-8 progress helper for parameter binding, varlen
builders and write codecs. Exact-capacity destinations remain byte-exact when
Node 26's encoder returns a short write; the helper completes the tail in the
same buffer without padding or temporary copies. Undersized destinations get
the typed `MINNOW_UTF8_CAPACITY` error. Stored strings also retain a leading
U+FEFF character. Released 0.x behavior and stored-format grammars are unchanged;
no migration is required.

The private 1.0 executor handles short UTF-8 encoder writes, including Node 26's
exact-capacity tail behavior, without truncating or refusing valid text parameters.
It keeps the measured byte count separate from reservation bounds and funds one
temporary encoding slice across sequential parameter slots. Result admission separately
includes frame metadata and construction workspace, so a fitting wide parameter result
cannot run out of its reserved progress lane under competing memory pressure. Released 0.x behavior
and stored formats are unchanged; no migration is required.

The private 1.0 devtools binding reads canonical results, detached catalog descriptions and
logical explain plans. Duplicate labels keep their column positions; exact integers, NUMERIC
and microsecond timestamps retain their canonical values. Metadata stays charged until receipt.
The released 0.x panel and public package entries are unchanged. Live devtools queries remain
explicitly unbound. No stored-format change or migration is required.

The shared parser now records each SELECT output's original label for the private 1.0
engine, which follows PostgreSQL for duplicate labels (`SELECT 1 AS x, 2 AS x` returns two
columns named `x`). The released 0.x engine keeps its numbered names (`x`, `x_2`) and its
results are unchanged. The main bundle measures 1,179,975 raw / 353,974 gzip bytes and OPFS
1,592,412 / 460,959; raise their raw/gzip caps once by 512/128. The combined worker/client cap
rises by 256 (573,743 measured) and the packed core cap by 250 (1,028,540 measured).
No stored-format change or migration is required.

The private 1.0 writer waits for temporary memory pressure while preparing retirement
metadata or column-group pages, instead of refusing a fitting write after idle row credit
was reclaimed. Optional dictionaries and resident retirement lists keep their smaller
fallbacks. Committed extent metadata keeps one owning charge through publication and reopen.
Native credit growth returns unused credit before waiting for more, keeping cancellation responsive.
No stored-format change or migration is required; released 0.x behavior is unchanged.

The private 1.0 storage writer keeps sealed-extent ownership in a charged fixed window and
spills larger histories through the existing native metadata inventory. Publication, staging,
snapshot loading and abort consume immutable cursors instead of copying a whole write's
extent list into memory. Descriptor ownership drains before its memory is released.
No stored-format change or migration is required; released 0.x behavior is unchanged.
The private 1.0 native writer now reports committed changes from surviving transaction undo.
Rollback and savepoint rollback discard their effects. Summaries include the real LSN and
separate catalog, snapshot-replacement and unknown-effect markers. A monotone publication
probe recovers missed notifications. Optional owner-session key history is bounded and charged;
missing continuity requires an explicit reset. This does not change stored formats, commit
codecs, ledger outcomes, or released 0.x behavior.

The private 1.0 rebuild adds native commit summaries and an internal live-query runtime.
Only committed changes invalidate queries; rollback and savepoint rollback discard their effects.
Failed replanning widens invalidation until a complete dependency proof is restored. Refresh and
reconnect honor teardown or another refresh requested from a loading callback, and owner
retirement cannot publish a late subscription. Parameter capture charges complete byte-buffer
capacity before making its private copy. Disposal drops private captures and queued replacements
while active consumer callbacks finish.
Disposal drains native admission, execution and sizing cleanup through a separate resource fence;
commit, durability and result-outcome boundaries are unchanged. Decoder errors preserve the
last accepted result and rekey watermark, so later updates can recover without losing notices.
Slow subscribers keep one unacknowledged result or error and coalesce later commits.
Recovery clears an error even when the successful query returns the previous rows. Live error
diagnostics omit stacks and bound copied details; oversized or refused diagnostics report
SQLSTATE `53200` while preserving the last good rows. The owner bounds retained
results and rekey history through memory accounting. Table-qualified rekey notices come from
accepted UPDATEs while the owner can cover the subscriber's gap. If that history is evicted,
the owner changes, the catalog changes, or a snapshot replaces the database, delivery explicitly
resets the result
instead of inventing rekey notices. Consumers must accept full snapshots on reset.
These paths remain unpublished until the 1.0 cutover. Released 0.x APIs and behavior are unchanged;
there is no stored-format change or migration in this work.

- The browser performance gate now binds every baseline to its SQL and dataset scale and refuses
  changed workloads before comparison. The S_q7 NUMERIC ROUND correction (`4e7b6a0c`) requires
  explicit hosted recalibration. Shared-runner R6 results are observations; absolute acceptance
  remains a release-blocking 1.0 item until a valid quiet-host acceptance record is committed.
  The qualified job is skipped without `R6_QUIET_RUNNER`; `version:check` and the publisher refuse
  major 1+ without the record. No scheduled job fails just to report missing acceptance.
  Targets and the database format are unchanged.

The private 1.0 write path keeps catalog and row checkpoints compatible across ALTER TABLE.
Row WAL now records stable column and index IDs, so dropping, adding or renaming a column
preserves surviving values when the catalog checkpoint advances before the rows. Added columns
keep their frozen missing values without copying them into every replayed row. Every publication
route, including staging and native maintenance, takes its table replay version from the checkpoint
catalog. Incompatible checkpoint versions are refused.
The unreleased native grammar advances to reader 10, writer 10, manifest 13 and commit body 9; the 1.0
format chain still starts with its first released writer. This fixes both
FTS-triggered reopen failures and native maintenance column misassociation. Released 0.x
behavior and formats are unchanged; this does not repair already-damaged development stores.

Boolean SQL regex operators (`~`, `~*`, `!~`, `!~*`) accept more inputs within the same
work and memory limits. Matching `"a".repeat(1000) + "!"` with `~`, `(a+)+$` previously threw `RangeError`
and now returns false; `(a*)*$` previously threw `RangeError` and now returns true, matching
PostgreSQL's empty match at the end. No migration or stored-format change is required.

The IndexedDB-only worker's gzip download budget increases by 128 bytes to account for
the bounded boolean regex matcher. Runtime work and memory limits are unchanged.

The unexported rebuild now has concrete native foreign-key action components, including
complete child-row spooling, shared row rules and original-identity rekey-follow. Omitted-update
follow checks uniqueness after its complete original-target group, preserving swaps and rotations;
explicit actions normally check child uniqueness before each action returns. While an implicit
follow group runs, nested user AFTER bodies wait for its completed uniqueness checkpoint.
Nested RI actions and FK checks stay immediate; uniqueness of original follow children,
including versions written by nested commands, is checked with the group. Unrelated rows
keep their usual checks. Deferred bodies retain their original trigger budget and row images.
A private compiled body host
seals complete modification inputs, uses typed OLD/NEW parameters and runs bodies without ending
the root statement. Its query workspace is funded by the root, and cancellation drains borrowed
inputs before releasing credit. A low-level root assembler connects the native graph and fences
its producer and complete end continuation; commit stays with its caller. The qualified private owner now supplies admission and SQL dispatch. Fixed decoder workspace is admitted before native source reads.
Wide native OLD-row reads now close their decoder and pin and return unused producer credit
before funding a larger ordinary read step. They no longer mistake that step for a value-sized
reserve loan. Cancellation waits for readmission cleanup.
Serialized-array CASE and COALESCE outputs can split into borrowed single-row steps when another execution holds the remaining memory. This keeps array bounds, element NULLs and encoded numeric scales unchanged.

Native OLD-image capture now funds its actual source at a fresh boundary. A resident
point read retains only its requested chunk after funding; a published read funds its
actual decoder growth. It no longer reserves a maximum-size published reader for every
small resident row. Retries reject a changed statement prefix and release source pins
and reservations before waiting for more credit. Source sizing also uses the measured
size of a short input instead of reserving output for absent rows. Oversized rows keep
their complete measured allowance. Input-only producers no longer reserve an unused
second modification spool, and a single complete-key probe avoids redundant locator sorting.
Queries sharing the writer's memory budget can also use the charged mixed-source
reader after a modification leaves both published rows and a new memory tail.
Native command commits keep the statement's protected-memory policy after its command scope closes. Commit funds its own work without waiting to reserve a future background merge; actual merges still fund their complete workspace before running.
The private native write owner now supplies a cancellable, invalidatable memory boundary.
It stabilizes writer/storage holdings before root funding, counts their protected memory
once, and preserves separate image and rule workspace. This boundary alone does not dispatch SQL; the qualified private owner consumes it.
No released API, stored-format or migration change is required.

The private 1.0 owner client accepts cancellation signals on buffered requests.
A mutation waits for the owner's terminal acknowledgement. Confirmed cancellation before
commit rolls it back; after the commit call starts, the actual commit or failure outcome wins.
Autocommit RETURNING rows remain withheld until commit is acknowledged; results inside an
explicit transaction remain provisional. Cancellation listeners
retire with the request. The wire cancellation error retains code and SQLSTATE57014.
Sent mutations that become unreachable now report an unknown outcome while retaining their
original request identity for late acknowledgement. Committed replay with lost RETURNING rows
stays distinct from an unknown outcome. Typed wire errors retain code, SQLSTATE and bounded
causes through a client-side domain registry. No published 0.x API or stored format changes.

The shipped engine’s fast path for SUM and AVG over floating-point columns adds values directly,
recovering overhead introduced by the 0.19.3 integer-exactness checks. SQL integer aggregates
still reject inexact intermediate results; floating-point accumulation order is unchanged.
No stored-format or migration change is required.

The nightly browser performance workflow explicitly installs the file-residency diagnostic
used by its export measurements. Owner latency samples use nanosecond-rounded intervals to
avoid rejecting exact browser-clock ticks because of binary subtraction artifacts. Performance
targets and baseline ratios are unchanged. The SQL gate also records CPU, runtime and host-load
context before its timed work so cross-runner flags can be investigated.

Private catalog capability validation now visits shared input objects once. External planning,
replay and loading keep their inspection checks; internal construction avoids repeatedly walking
the resident catalog on every DDL or replay step. This changes no stored bytes or released formats.

The private 1.0 catalog requires understanding of every present semantic field, including
conditional type, vector and WAL operands. Read-only catalog inspection may skip unknown
optional fields; writable opens and replay refuse them. Catalog planning also refuses inspected
operands before copying them, including nested records inside fresh mutation or replay wrappers.
Unknown optional payloads are not
retained for rewriting. Required features remain sorted, unique and checked against their
catalog sections. This tightens unreleased MCAT admission without changing the field framing
or released 0.x formats. Separate root reader/writer gate allocation remains with the format track.

The private 1.0 catalog reads Date defaults and frozen backfills through captured Date
intrinsics, so instance method overrides cannot replace the stored value. Integer backfill
metadata also retains the API distinction between `-0` and `0` through WAL and checkpoint
reopen; integer row values remain SQL zero. This adds a required-understanding MCAT column
source flag to the unreleased format chain. Released 0.x behavior and formats are unchanged.

The private 1.0 catalog retains whether a default came from a SQL expression or a literal,
and the literal's original value type. Negative numbers, signed zero, Date values and NUMERIC
number/string inputs survive introspection and reopen. Repeating an unchanged schema remains
a no-op, including expression defaults such as `TRUE`. ALTER, default removal and counter
adoption keep that metadata coherent. A small required-understanding discriminator uses the
existing SQL spelling; large literals are not stored twice. This extends unreleased MCAT
column records without changing field framing, released 0.x formats or behavior.

Initial private 1.0 schema migrations retain literal and generated frozen backfills. A generator
runs once; repeating the same migration after WAL or checkpoint reopen remains a no-op. The
API fractional-number shortcut applies only to Float64; SQL REAL defaults requiring a runtime
cast keep their explicit `0A000` refusal instead of storing a rounded or overflowing value.
Released 0.x behavior and stored formats are unchanged.

The private 1.0 catalog keeps informational foreign-key target names after the native catalog
retires a parent. Later unrelated child changes preserve the retired target identity, including
when another table reuses its name. Two required-understanding fields extend the existing MCAT
foreign-key record; existing field framing and development format selectors stay unchanged.
This is private catalog metadata, not a change to the shipped SQL parent-drop policy or released
0.x bytes. The final 1.0 extension and reader/writer policy remains under review.

The private 1.0 schema-table lowering preserves API-supplied frozen backfills at creation,
including fractional numbers and both timestamp kinds. Ordinary WAL and checkpoint reopen
retain these values separately from insert defaults; generated columns cannot also declare a
backfill. This fixes private catalog metadata only, without changing released 0.x behavior,
public APIs, catalog framing or format selectors.

The private 1.0 text decoder preserves leading U+FEFF characters. Full-text document limits
count these stored characters, even when the tokenizer treats them as whitespace.

The private 1.0 write path protects prepared full-text insert parts before WAL publication and
commits their claim with the accepted rows. Checkpoints retain the actual commit LSN before
advancing global coverage. If preparation cannot fit or its source is unavailable, the same
commit invalidates acceleration and searches continue by exact scan. This changes unreleased
native manifest/WAL bytes only; it does not change the shipped 0.x engine or require migration.
Native accepted updates, deletes and notified upserts atomically record table-wide FTS
invalidation with their rows. This history survives checkpoint/reopen even when no index
is declared; zero-row and rolled-back commands do not invalidate. A missing or stale native
write renderer also invalidates acceleration rather than rejecting accepted rows.
The private SQL modification executor now notifies this history for accepted UPDATE FROM,
DELETE USING and both ON CONFLICT write arms. Coalesced inserts retain one funded undo
entry and preserve any accepted upsert marker; statement and savepoint rollback remove
their FTS effects together with the rows. Both statement and end signals cancel FTS admission.
Completed native index merges return their working credit before reserving the next
maintenance step, so reads under a small memory cap can follow keyed modifications
without a circular admission wait.
No supported 1.0 stored-format predecessor exists yet.

The unexported rebuild now executes INSERT VALUES, INSERT SELECT, UPDATE and DELETE through
its native statement writer for scans, index lookups and bounded index ranges. RETURNING reports inserted rows,
new UPDATE values and old DELETE values through charged spillable storage, and delivers
rows only after the statement succeeds. ON CONFLICT supports primary and unique arbiters,
permuted composite targets, DO NOTHING (including a bare target), and DO UPDATE with
EXCLUDED and WHERE. An asynchronous arbiter lookup consumes its completed result once, so progress does not
depend on retaining the read in a cache. OLD-row conflict fetches decode only the selected
physical row, including when its memory segment publishes between capture and fetch.
Oversized conflict proposals fail the same index-key
limit as plain INSERT before arbitration encodes or copies the key; private key conversion
uses bounded call arity. A repeated affected target rolls back the statement; assignments to
arbiter or primary-key columns are refused as in the shipped engine. Proposed rows are
validated before arbitration: a conflicting DO NOTHING row with a NOT NULL violation is
rejected, matching PostgreSQL (the shipped engine currently skips that check).
Native index inputs retain original row locators and suppress repeated probe matches.
Point, IN-list and range queries, including indexed inputs beneath joins, filters, projections,
sorts and LIMIT, share complete query admission without a diagnostic option. Large IN lists
stream key materialization and use a bounded, spillable bitmap to suppress duplicate query
rows; modifications and partial probes retain spillable locator sorting. Serial join inputs
reuse cursor workspace after each input closes. Invalid constant key casts are checked
before the first probe, even with LIMIT. Composite-prefix reads use scans
when nullable suffix columns prevent the index from covering every matching row.
Index keys serve equality, IN and composite equality prefixes only under byte collations
(none, `C` or `default`); a predicate under another collation stays a filter and keeps the
executor's typed 0A000 refusal, as a scan does.
Reads use the pinned statement
snapshot; statement errors roll back earlier rows. Unique and foreign-key checks use the
existing write path. Uniqueness is checked at statement end: a later NOT NULL or CHECK
failure wins over an earlier duplicate key, unlike PostgreSQL. For example, an existing
primary key followed by a null in a NOT NULL column reports the null error; the shipped
0.x engine reports the duplicate primary key first.
Some multi-row key updates that PostgreSQL rejects succeed when their finished keys are
unique. Either kind of failure still rolls back the whole statement. CHECK constraints and
stored generated columns now use the shared, charged row-rule program, retained through native
FK actions. Set operations retain their
operator-specific progress-copy allowance when no DML override applies. Generation runs inside the
statement rule scope; an earlier row's NOT NULL or named CHECK failure precedes a later
row's generated-expression error. Closed text sets remain enforced alongside CHECK and
generated columns, including conflict proposals and assignments; violations retain their
column identity and the first invalid row. Direct generated assignments remain refused; DEFAULT
recomputes the value. Modification input uses a charged, bounded spill spool; read
reservations retire before the writer starts, so a writer waiting for memory cannot pin
its own producer. Single-table UPDATE and DELETE avoid statement-wide target sets;
UPDATE FROM visits matching source rows in source order. Joined modifications and upserts
track repeated native row identities with a fixed charged bitmap cache and a spilled paged
directory. Joined/USING and conflict-update SQL writers require that admitted tracking
capability before writer lookup; raw executor callers cannot fall back to an uncharged Set.
Duplicate suppression follows row-rule evaluation. Single-row upsert writes
coalesce contiguous undo ranges without crossing statement or catalog boundaries, keeping
commit projection bounded. Prefix-pinned UPDATE/DELETE recheck pin lifetime after asynchronous
repeat tracking, including the final target in a batch. A released pin cannot authorize a write.
The shipped engine and stored formats are unchanged.

The unexported rebuild casts integers, NUMERIC (keeping scale), float4/float8 (PostgreSQL's
shortest spelling), boolean, date, time, timestamp, timestamptz (UTC), interval (including
`infinity` / `-infinity`), uuid, JSON/JSONB and arrays to text with PostgreSQL's default output
formats. `value::text` and `text || value` now work in the rebuild. Array text shares the full-text
renderer's PostgreSQL quoting. The shipped engine, public API and stored formats are unchanged; no
migration is needed.

The private trigger runtime adds typed OLD/NEW parameter scopes. Repeated references share
one charged copy, wide values copy in cancellable fragments, and image borrows end before
body execution. The non-ending body protocol seals input, retires copied parameters before
writes, and fences input retirement before releasing its prefix pin, including cancellation
during cleanup. These components now serve qualified private ordinary-owner SQL; the released 0.x engine is unchanged. The injected
named controller merges user and referential-action events, preserving statement FIFO and
nested body-command drains; it does not enable native SQL firing by itself.

The private rebuild adds a spillable AFTER-event queue with bounded metadata. It preserves
the shipped limit of two derived writes, including terminal RI work with a spent
trigger budget. Child events append behind the existing frame; pending IO and continuations drain before cleanup. The qualified private ordinary owner consumes this queue for row triggers.

The private trigger runner's current-prefix pin has a read phase, then a locator-only phase.
It refuses data rereads, including from pre-created index cursors, after statement mutation
begins, while later write batches retain locator resolution. Generated prefix tests cover publication, index maintenance, cancellation,
and native row-account and reader-registration cleanup; component fixtures do not install an owner dispatcher.

The private 1.0 catalog retains exact DELETE/UPDATE foreign-key actions and records omitted
`ON UPDATE` as an explicit row-identity follow mode, preserving Minnow's documented difference
from PostgreSQL. The native schema inspector exposes the effective actions and stored trigger
identities. Its catalog metadata type can describe the added action spellings and optional
`onUpdate`; consumers with exhaustive action switches should handle the added spellings.
The shipped 0.x SQL input/runtime behavior stays unchanged. Duplicate action clauses
are refused with PostgreSQL's syntax error in the native front end. Native action execution and
row firing use the private owner's qualified integration; metadata alone does not execute them.
Low-level raw executors still refuse explicit native ON UPDATE modes, ON DELETE SET DEFAULT
and informational rekeys with 0A000; use the qualified ordinary-owner route.
Non-key updates, DO NOTHING and enforced omitted-update follow remain executable.
The shared parser and schema-action comparison measure 1,179,776 raw / 353,876 gzip bytes
for the main bundle, 1,592,207 / 460,862 with OPFS, and 1,588,242 / 458,212 for the
IndexedDB worker. Raise their raw/gzip caps once by 512/256, 512/256 and 768/128 bytes;
raise the combined worker/client cap by 256 (573,644 measured) and packed core cap by
500 (1,028,455 measured). Standalone-client, unpacked and private-input limits stay.

The private 1.0 catalog adds dialect-versioned trigger definitions, stable OLD/NEW and target
column dependencies, and CREATE/DROP TRIGGER lowering. WAL/checkpoint reopen retains trigger
identity and ordered bodies; dependent schema changes are refused. This changes unreleased
catalog bytes only. Runtime firing and the referential-action hook arrived later in this
release line; see the native row-trigger entries above.
The native-only name-folding guard adds 99 raw / 28 gzip bytes to the shared main entry,
100 / 27 to OPFS and 100 / 28 to the IndexedDB worker. Raise only the IndexedDB worker's gzip
cap once by 128 bytes (457,994 measured, 10 over the prior cap); package isolation stays intact.

For the 1.0 cutover, trigger/FK ordering follows PostgreSQL rather than the 0.x cascade-first
behavior. Parent BEFORE triggers run before the parent mutation. Referential actions and user
AFTER triggers share trigger-name order; child changes fire child triggers, and their queued
AFTER events may follow remaining parent AFTER events. For example, a parent BEFORE DELETE
trigger that writes an invalid value into a child row now fails its CHECK and rolls back the
delete; 0.x could cascade-delete that child before the BEFORE trigger ran and succeed.
The rebuild folds unquoted trigger names to lowercase and reserves the exact resolved-name
prefix `RI_ConstraintTrigger_` for system triggers (SQLSTATE `42939`, `reserved_name`). The
0.x engine accepts user names in that namespace; rename quoted names such as
`"RI_ConstraintTrigger_audit"` before cutover. Names outside it follow PostgreSQL's name order.

The private 1.0 write path adds separately owned current-statement read pins and validates
body-writer locator origins, for trigger substatement integration. Released pins retire from
the root's active ownership set; commit and rollback close remaining pins. The private image
registry sizes variable NEW values from stored metadata before writer preparation, without
decoding their payloads or retaining a value lease across that wait. No shipped behavior,
public API or stored format changes.

- The private 1.0 row-rule evaluator preserves PostgreSQL's first error across generated
  expressions, NOT NULL and CHECKs when batch evaluation fails. CHECKs use constraint-name
  order. Successful generated batches retain vectorized evaluation; shipped 0.x behavior and
  stored formats are unchanged.
  Native column validation also preserves row order when a caller supplies CHECK kernels
  without a complete-row validator: an earlier row's CHECK precedes a later row's NULL,
  and an earlier row's NULL precedes a later row's failure in another column. Batch width
  and inactive rows do not change the reported constraint or column.

The unexported rebuild retains `GENERATED ALWAYS AS IDENTITY` in its catalog and applies
PostgreSQL's assignment rules: omitted values and DEFAULT use the owned sequence; explicit
user values fail with 428C9, including UPDATE, upsert, MERGE and batch inputs. The published
0.x engine keeps its existing counter-alias behavior. This adds a required semantic field to
unreleased rebuild catalog records; no released format or public API changes. The shared
query front end grows slightly: each engine entry's raw size cap rises once by 512 bytes, and the
main and OPFS gzip caps by 128 bytes each; client bundle and isolation limits are unchanged.

The unexported rebuild adds charged, statement-owned CHECK and stored-generated-column
kernels shared by ordinary writes and foreign-key actions. CHECK passes NULL. Generated
expressions, NOT NULL and CHECK validation preserve row and constraint-name error order;
this ordering claim does not cover unique or foreign-key checks. Generated recomputation
keeps the old row intact for key checks.
This internal module changes no published behavior or stored format. DML routing now uses
these kernels; the qualified private owner also uses them for trigger firing.

The unexported rebuild retains named enum identities, owned identity and schema counters,
managed table/view flags, index directions, view outputs and stable expression dependencies in
the versioned catalog. Named type references survive expression folding, and stored view
dependencies include unused CTE bodies and recursive steps. Compatible view replacement preserves identity.
Stored views keep their definition-time source columns and referenced-view output prefixes,
so adding a column or appending a view output does not widen an older wildcard view.
Dropping unrelated columns preserves all remaining generated/CHECK dependency identities,
and adding a named-enum column retains its type identity across checkpoint and reopen. Native catalog-only
column changes preserve frozen backfills and older snapshots across publication and replay.
The owner-local migration entry point checks the catalog version under the writer lock, applies
changes atomically, validates NOT NULL against live rows and protects unmanaged objects.
Closed schema text sets retain text ordering; explicit schema counter values advance their owned
sequence. This changes unreleased rebuild bytes only; the published engine and its formats are
unchanged. These catalog additions select development reader 5, manifest 6 and commit body 4.
Portable snapshot catalog and sequence capture now reuse the native catalog grammar and preserve
restart horizons at pin time, including sequence values emitted beyond a strict row snapshot's
durable LSN. A pending strict-mode DROP retains its emitted horizon until the DROP is durable,
so an export pinned to the earlier catalog cannot reuse a sequence value. Portable load rebuilds native primary, unique, secondary and
foreign-key indexes, checks their values before publication and keeps an existing target intact
on pre-publication quota failure or cancellation. CHECK, trigger/FTS and managed snapshot scope
still refuses explicitly;
native FTS scan and durable FTS declarations are retained by these catalog changes.
The shared parser provenance adds 1,226 packed bytes; its packed cap rises once by 1,500 bytes,
and the combined worker/client download cap rises once by 768 gzip bytes. Engine entry bundle
caps rise once by 2 KiB raw and 768 gzip bytes; the larger adapter measures about 450 KiB gzip. Rebuild code stays
excluded from published packages.

### Planned 1.0 cutover: no key forwarding

The 1.0 rebuild removes key forwarding (plan decision D14). A rekey,
`UPDATE t SET id = <new> WHERE id = <old>`, still moves the row, and every declared reference
follows in the same commit. But the old key is free at once, as in PostgreSQL: it no longer
reads or writes the row, it no longer counts as taken, and a new row may be inserted with it.
`keyForwardRetentionMs`, `resolveKey`, `resolveKeys`, `onKeyChanges`, `subscribeKeyChanges`, and
`mergeKey` are not part of 1.0, and 1.0 stores no forwards table. Live deliveries in 1.0 still
carry `keyChanges` for rekeys the current owner session saw.

Migration for offline sync: when a record created under a temporary key gets its server key, run
the rekey and switch every key held outside the database (UI state, outboxes, queued requests) to
the new key at the same time. Keep temporary keys out of the server's range, so a stale one never
names another row. To merge a temporary row into an existing server row, update the referencing
rows to the server key and delete the temporary row in one write scope. The
[rekeying guide](/docs/engine/rekeying#10-cutover-no-key-forwarding) has the details. This changes
no shipped 0.x behavior or stored format.

`@minnowdb/core/testing`: `SimulationDriver` gains an optional `keyForwarding` flag. It defaults to
`true`, the 0.x behavior, so existing drivers are unchanged; a driver for an engine without key
forwarding sets it to `false`, and the interaction simulator's model then frees a retired key at
once.

### Planned 1.0 cutover: full-text search

The unexported 1.0 engine lowers MATCH/BM25 and evaluates them by scan. BM25 uses the whole
visible base-table corpus before WHERE/LIMIT, with exact document-frequency unions for
multiple columns and prefixes. Its raw-column spool spills under memory pressure; tokenizer
workspace and score buffers are admitted before allocation.

Array documents are bounded by their rendered character length, so legal BIGINT arrays
larger than 64 KiB on disk remain searchable. Array quoting uses PostgreSQL's whitespace
set exactly, including near the 16,384-character boundary. Rendering visits elements without
retaining a decoded array tree; its workspace stays funded before allocation. This changes
no shipped 0.x behavior or stored format.

Document renderer version 2 deliberately uses PostgreSQL text forms for TIME and SQL arrays:
fractional TIME zeros are dropped, and arrays use PostgreSQL quoting/escaping rather than the
original JSON-array spelling. JSON follows `json::text` source-text preservation; JSONB follows
canonical PostgreSQL JSONB text, including numeric display scale. These forms may change
search terms compared with the 0.x tagged renderings. Ordinary scalar rendering and the
version-1 tokenizer/scorer semantics are unchanged. The shipped 0.x engine stays on renderer
version 1 with unchanged behavior. The 1.0 cutover requires a new database; its postings will
be built from renderer-2 values. The scan route adds no public API and changes no shipped stored format.

Full-text tokenization, plain-value document rendering and BM25 scoring now share an internal
implementation between the shipped engine and the rebuild. Query behavior and stored formats
are unchanged; no migration is needed. The row adapter avoids an extra iterator per search;
NULL-only documents skip temporary matching/scoring arrays. The shared module adds 868 packed
bytes to the core tarball; its packed cap rises once by 1,000 bytes.

The unexported rebuild replaces generic JSON catalog persistence with versioned binary catalog
records, bounded native catalog pages and matching logged catalog changes. Unknown required
fields and versions are refused; exact typed values survive
rewrites. Reachability and reclamation include every catalog page. Fields use separate ID and flag
bytes; reserved flags and inconsistent type, vector and reference shapes are refused. Logged
catalog changes bind their expected predecessor and resulting version before row replay.
Informational foreign keys may retain a dropped parent across checkpoint and reopen. Live
safe-integer payloads reject nonfinite, fractional, unsafe and negative-zero values; NULL payloads
stay uninterpreted. Reserved future semantic FTS fields refuse even when marked optional.
This changes unreleased
rebuild bytes only (original FTS allocation: reader 4, manifest 5, commit body 3; the catalog
extensions above select 5/6/4). No supported next/ writer has shipped.
The development format now registers bounded native full-text root, term, posting, document
and append-delta pages plus portable per-column definitions. Definitions survive catalog WAL
replay/checkpoint; native page references and build leases remain outside the portable catalog.
FTS page references are checked against their extent bounds and the 256 KiB limit before
reading bytes, including the initial root. Impossible term counts and key fences are refused
as corruption without reading child pages. These validation fixes change no stored grammar.
This storage foundation does not build indexes or select an indexed query route. Snapshot
postings maintenance and rebuild are later integration stages.
The published 0.x engine and its stored formats are unchanged; no migration is needed.

The unexported rebuild can retry an over-cap memory-source recipe by retaining one
existing, owner-charged chunk through publication. Small wide-column scans no longer
reserve the largest possible future metadata graph before they can read their rows.
Already-fitting plans keep their previous path. Published prefixes use validated
page bounds and preserve snapshot visibility. Closing the write path keeps resident
source buffers charged until existing read snapshots release them, including scans
already in flight. No public API or stored-format change.

The unexported rebuild shares one charged decoded-key pair across JSON aggregate grouping
and internal sorts under memory pressure, rather than summing workspace across all keys
and helpers. Wide literal grouping keys can now fit below the same memory cap. Ordinary
sort caches remain available when admitted. Completed resident input sorts release
unused decoded caches and growth before handing rows to the aggregate, preserving
their reusable fixed credit. No public API or stored-format change.

The unexported window executor funds its initial peer flags from existing prepaid emit
workspace, avoiding a below-cap refusal under competing memory grants. Shared window
buffers count only their uncovered overflow bytes; native minima are unchanged.
No public API or stored-format change; no migration is needed.

The unexported rebuild registers durable group deletion bitmaps under the enclosing group-page
version. Reads now refuse wrong lengths or nonzero unused bits with a typed corruption error.
The registry completeness check independently inventories persistence calls and durable
references. No stored-byte, version or public API change; canonical existing bitmaps remain readable.

The unexported rebuild centralizes durable versions, codec tags and reserved-zero bits.
Decoders refuse unsupported selectors with typed errors. Native root slots now carry a
checksummed minimum-reader and manifest-format barrier, checked before owner epoch updates
or OPFS file creation. An older reader therefore cannot fence a newer writer before refusing.
This changes unreleased rebuild bytes only; the shipped0.x engine and its stored formats are
unchanged. No supported next/ format has shipped; its upgrade chain starts at released1.0.
Portable snapshot export/load is implemented privately for validation; no public snapshot API is
available yet.

The rebuild's 0.x refusal also covers partial OPFS trees, including a surviving
`wal-acknowledgements` file. Unknown directory contents are refused before native file creation.
An I1 writer that races native open and keeps its connection receives the same actionable
`MINNOW_LEGACY_DATA` refusal. No public API or stored-format change; old bytes remain untouched.

The planned 1.0 storage reset starts a fresh supported-format chain; there is no 0.x-to-1.0
converter. The unexported rebuild refuses existing 0.x IndexedDB and OPFS databases with
`LegacyDataError` (`MINNOW_LEGACY_DATA`) before changing old data or creating a replacement.
This includes readable OPFS directories in contexts without sync handles. Use a new database
name or explicitly delete the old database. The current 0.x engine and its compatibility
readers are unchanged; future upgrade and frozen-fixture obligations for the new chain start
with the first released 1.0 writer.

The unexported rebuild sizes JSON aggregate semantic grouping workspace from grouping
keys separately from payload columns. Wide payloads with small JSONB keys no longer
inherit the key decoder's multiplier and falsely exceed the query cap. Decoded grouping
workspace is reserved only at the consumers that use it, rather than copied into every
progress lane and later delivery phase. Aggregate ORDER BY helpers independently fund
their actual structural ordering keys. Outer sorts and windows reserve their own key
workspace after handoff; aggregate results use measured checkpoint fields rather than
unrelated input literals. Wide stored array boundaries compare byte-valued elements
directly, preserving small-cap execution under competing memory pressure. Shipped behavior,
public APIs and stored formats are unchanged; no migration is needed.

The unexported rebuild now executes JSON array/object aggregation with primitive, JSONB and SQL-array
grouping keys and whole-row JSON rendering,
enabling all 66 frozen catalogue cells. Aggregate ORDER BY, FILTER, NULL policies, duplicate
keys and output text match PostgreSQL. Whole-row rendering preserves duplicate and quoted
field names independently of internal binding ids. Group boundaries use PostgreSQL equality;
wide representative keys spill without retaining a progress loan between rows. Tiny scalar
aggregates use a smaller fixed workspace. Growing groups use charged native spill fragments and
cancellable admission. Direct delivery accepts a single final aggregate value at half the cap;
its next byte reports typed `53200`. Result-owned delivery avoids another payload copy. The shipped engine,
public API and stored formats are unchanged; no migration is needed. Native parser/optimizer
provenance adds 2,029/2,029/2,031 raw bytes to main/OPFS/IndexedDB (810/839/711 gzip)
relative to the constructor front end. Their raw caps rise by 2,304 bytes and gzip by
896/896/768 across the aggregate and field-identity changes. Before rebase, the worker plus separate client
measured 572,499 gzip bytes; its combined cap rose by 768, with the client unchanged. The core
tarball measured 1,025,206 packed bytes on that baseline. After integration with main `92b8e192`,
it measures 1,025,470 packed and 4,442,940 unpacked bytes. The combined packed cap is 1,025,500,
750 bytes above main's 1,024,750; no further increase is needed. Private rebuild/test inputs
remain excluded; unpacked and isolation budgets stay unchanged.

The unexported rebuild's JSON and JSONB constructors now preserve PostgreSQL's float4/float8
decimal spelling at rounding and exponent boundaries, including subnormals and signed zero.
The ordinary path reuses proven native shortest digits; exact interval arithmetic remains for
midpoint and decimal-tie cases. This avoids a BigInt search for each ordinary float value.
This fixes float values whose JavaScript spelling lost digits in JSONB. Shipped SQL behavior,
the public API and stored formats are unchanged; no migration is needed.

The unexported rebuild now constructs typed JSON objects and arrays, including the SQL
`KEY … VALUE` form and PostgreSQL's `json_build_*` / `jsonb_build_*` spellings. It preserves
PostgreSQL's text formatting, exact numeric scale, duplicate keys, escaping and NULL policies.
Growing results use charged spill checkpoints and cancellable re-admission. JSON aggregation and whole-row rendering now use the same controller. Results use charged, result-owned delivery buffers
that transfer to consumer frames without another payload copy. A direct scalar delivery reserves
two serialized row sizes plus bounded I/O, metadata and owned inputs; nested consumed values
are retired. Transient pressure waits cancellably, while a complete irreducible recipe larger
than the whole cap reports typed `53200`. The shipped engine, public API and stored formats
are unchanged; no migration is needed. Private JSON call metadata adds 618 raw bytes to each
engine entry (193/211/174 gzip bytes for main/OPFS/IndexedDB). Their measured raw caps rise
once by 768/768/512 bytes and gzip by 128/256/256 bytes; the client bundle is unchanged.
The generic worker plus separate client measures 571,749 gzip bytes; its combined cap rises
once by 256 bytes. The core tarball measures 1,024,131 packed bytes; its packed cap rises once by 500 bytes to
1,024,250. Private rebuild code and tests remain excluded.

The unexported rebuild evaluates LAG/LEAD offset expressions only for demanded output rows,
and evaluates a default only when that row has no target. LIMIT does not
evaluate later offset errors or volatile defaults. A matching output partition/order prefix
uses a globally ordered window path without forcing later frames through a redundant result
sort; mismatching orders keep that sort. Published parser restrictions are unchanged.
No public API or stored-format change; no migration is needed. The shipped lazy LAG/LEAD
evaluation adds 264 packed bytes to the core tarball; its packed cap rises once by 500 bytes.

The unexported rebuild now reserves complete EXCEPT and hash-join progress steps before
borrowing. Large keys, representative rows and spill pages no longer ask for a second loan
while retaining the first under competing memory pressure. Key bounds count repeated join-key
positions, including partition forwarding, chunk replay and saved continuations. Key bounds
follow individual columns and parameter slots, so tiny repeated keys do not multiply unrelated
payload bytes or cause a false over-cap refusal. Wide spill rows borrow their input
payload, and single-row joins borrow build outputs. Shipped SQL behavior, public APIs and stored
formats are unchanged; no migration is needed.

The unexported rebuild now executes text-to-JSONB casts, JSONB extraction and exact canonical
JSONB text, including decimal scale, duplicate keys and Unicode validation. Invalid documents
keep PostgreSQL’s error order, including competing Unicode, token and numeric range errors. Expanding values use
charged spill checkpoints and cancellable re-admission through unary, EXCEPT, join and window
parents. Eligible hybrid aggregates use the same handoff path; completed join builds are not
read again and window input order is preserved. Potential cuts retain the ordinary window
fast routes through empty handoffs and until a nonempty checkpoint requires conversion. JSON paths remain refused; aggregation and whole-row rendering are covered above. The shipped engine, public API and stored formats
are unchanged; no migration is needed.

The unexported rebuild now keeps `DATE_PART(text, INTERVAL)` as PostgreSQL's double precision
result, while `EXTRACT` remains exact `NUMERIC`. This also restores overload rejection such as
`round(date_part(...), 6)` (`42883`). Date/time `DATE_PART` execution remains explicitly unsupported;
its declared result type is double precision. The shipped engine's alias, public API and stored
formats are unchanged; no migration is needed. Private parser provenance adds 248 raw bytes
to each engine entry (95/86/111 gzip bytes for main/OPFS/IndexedDB). Main and OPFS raw size
caps rise by 256 bytes once, and OPFS gzip by 128 bytes; other caps remain unchanged.

The unexported rebuild core now executes finite calendar interval addition/subtraction, exact
interval EXTRACT and interval comparisons. Integer/timestamp GENERATE_SERIES in FROM streams without a
hidden row cap. Fixed-width UNION ALL recursive CTEs use bounded FIFO work tables that spill under
the memory governor, with cancellation, task yields and demand. This enables unchanged catalogue
guide-14/15. Other recursive shapes and numeric series remain explicit typed refusals. Native-only
parser provenance preserves interval microseconds and series arity; shipped SQL behavior, public
API and stored formats are unchanged. No migration is needed.

The unexported rebuild executor now runs `EXCEPT` and `EXCEPT ALL` with PostgreSQL's duplicate
and NULL semantics. Hash counts spill under the memory governor through the shared spill pool,
with a bounded page directory and collision fallback. This enables unchanged catalogue guide-18.
Unsupported equality types remain explicit typed refusals. The shipped engine, public API and
stored formats are unchanged; no migration is needed.

The SELECT guide and internal analytics catalogue's guide-9 JSON example now cast the document to `JSON`,
resolving PostgreSQL's ambiguous untyped extraction operator (`42725`). Its data and path are
unchanged. PostgreSQL, the current engine and the private rebuild return the same text result.
The rebuild now has charged, cancellable JSON extraction kernels that preserve raw number text,
duplicate keys and whitespace. JSON aggregation and whole-row rendering now execute as described above. Published runtime behavior, public API and
stored formats are unchanged; no migration is needed.

Affected packages: `@minnowdb/core` (SQL feature metadata and compatibility documentation) and
`@minnowdb/devtools` (failure explanations, for its next release after 0.3.9).

The compatibility page, SELECT/DDL guides, and agent rules now explicitly document that timestamp
literals and values in the current engine keep millisecond precision and discard extra fractional
digits. Runtime behavior, public API, and stored formats are unchanged; no migration is needed.

The SQL feature matrix now records the existing refusal of parameter frame offsets, including
`ROWS $1 PRECEDING`. The SELECT guide and compatibility notes also distinguish fractional
`RANGE` offsets over integer keys (accepted here, rejected by PostgreSQL with `0A000`), validation
before execution on empty or NULL-only input and under `LIMIT 0`, differing error messages, and
public double-precision distances. These records describe existing public behavior; exact
NUMERIC distances in the unexported rebuild executor do not change the public contract.

Devtools' generated failure explanations now include the parameter-offset refusal and the
clarified frame-compatibility notes from the matrix.

**Size note:** the SQL feature metadata adds 402 packed bytes and raises the core tarball cap
from 1,022,500 to 1,023,000 bytes. Timestamp source and precision-admission metadata adds
200 packed bytes over the JSON_TABLE baseline: that tarball measured 1,023,032 packed bytes
and 4,434,467 unpacked bytes. Its packed cap moves up once by 250 bytes to 1,023,250. Private rebuild code and test suites
remain excluded. Native interval/series provenance adds another 499 packed bytes: 1,023,531
packed and 4,436,274 unpacked bytes. Its packed cap moves up once by 500 to 1,023,750.
Main, OPFS and IndexedDB bundles add 514 raw bytes and 151–180 gzip bytes. Their raw caps move up once
by 512; the main-entry and IndexedDB-worker gzip caps move up by 256. The OPFS gzip,
unpacked-size and standalone client/isolation caps remain unchanged. The generic worker plus
its separate client measures 571,449 gzip bytes; that combined cap moves up once by 256 bytes.

**Migration:** no stored-format change. Existing parameter frame offsets remain refused; use
numeric literals. Consumers of SQL feature metadata should handle the added entries by ID.
The unexported rebuild core now lowers and executes numeric `percentile_cont`,
`percentile_disc` and `mode` aggregates, including grouped queries with constant or parameter
fractions. Ordered values use the shared
sort and spill pool. This does not change the shipped SQL engine or public API. Stored formats
are unchanged; no migration is needed. Interval interpolation and mixing ordered-set calls with
ordinary aggregates remain explicitly unsupported in the rebuild core.

The unexported rebuild core also executes two-argument `ROUND(numeric, int4)` with
PostgreSQL's exact decimal rounding, result scales, special values and overflow errors.
Signed integer literals keep PostgreSQL's boundary types during lowering, so the minimum
int4 literal is accepted as a ROUND scale; arithmetic expressions keep their resolved types.
The rebuild's literal plan-cache scanner keeps those signed types too.
One-argument ROUND and float ROUND remain unsupported there. Public API and stored formats
are unchanged; no migration is needed.

Retail console queries and the analytics catalogue now cast plain-number inputs to `NUMERIC`
before two-argument `ROUND`, matching PostgreSQL's overload. The SELECT guide already used
this form. The legacy float overload is planned for removal when the rebuilt engine becomes
the default. This changes example SQL, not the shipped runtime, public API or stored format;
no migration is needed.

The unexported rebuild core now executes timestamp `DATE_TRUNC` in its fixed UTC session,
keeps DATE literals in native date vectors, and executes constant `JSON_TABLE` TEXT/INTEGER rows
through literal `UNION ALL` folding. JSON_TABLE declarations keep their types even for NULL-only rows.
Unsupported JSON value types and set-operation shapes retain explicit typed refusals.
Recursion supports fixed-width `UNION ALL` work tables, simple seeds and linear filter/project
steps; other recursive shapes remain refused. The internal catalogue records each remaining
reason and its PostgreSQL outcome.
These changes do not alter the shipped SQL engine, public API or stored formats; no migration
is needed.

**Bundle sizes:** JSON_TABLE declaration metadata adds 451 minified raw bytes to each engine
entry. Measured raw/gzip sizes are 1,172,659/351,184 bytes for the complete main entry,
1,585,069/458,168 bytes with OPFS, and 1,581,102/455,735 bytes for the IndexedDB worker.
Their raw caps each move up once by 512 bytes. Gzip caps, the worker application's main-thread
budget, and package tarball caps stay unchanged.

The unexported rebuild core now subtracts DATE values as whole days and finite timestamps as
INTERVAL values with PostgreSQL's day and microsecond fields. DATE, TIMESTAMP, TIMESTAMPTZ and
finite INTERVAL values cast to unbounded TEXT in PostgreSQL's default output styles and UTC.
SQL TIMESTAMP literals retain all six fractional digits through lowering and optimization,
including comparisons at microsecond boundaries; JavaScript Date inputs keep millisecond
precision. The rebuild admits explicit TIMESTAMP/TIMESTAMPTZ precision 6 and refuses other
precision modifiers instead of silently skipping their rounding. Timestamp row values keep their separate ISO representation. Bounded temporal text casts remain
explicitly unsupported; infinite INTERVAL values now cast to `infinity` / `-infinity` (see the text-output
cast entry above). This changes the private rebuild
executor; the shipped SQL behavior, public API and stored formats are unchanged. No migration is
needed.

Timestamp source and precision-admission metadata adds 326 minified raw bytes per engine entry.
Current raw/gzip sizes are 1,172,985/351,332 bytes for the main entry, 1,585,395/458,305 with OPFS,
and 1,581,428/455,871 for the IndexedDB worker. Only the IndexedDB raw cap moves up once by
512 bytes; the other bundle caps stay unchanged. The packed-size adjustment is recorded above.

The unexported 1.0 rebuild reads a bound integer, float, `NUMERIC` or text parameter as PostgreSQL does: as text, given to its type's input function. A number or boolean bound to a text parameter (`SELECT $1::text` with `-2`, or `textcol = $1`) used to fail with SQLSTATE 22023 ("text value expected"); it is now its text, `'-2'`. A value that does not fit a numeric parameter used to fail with 22023 too. Now it fails with PostgreSQL's code and message: 22P02 ("invalid input syntax for type integer: "v5"") or 22003 ("value "2147483648" is out of range for type integer"). Text that the type's input function accepts, such as `'5'` for an integer, is now accepted. The integer and `NUMERIC` input functions, for parameters and for constants such as `'0x1F'::int`, take PostgreSQL 16's forms: `0x`, `0o` and `0b` integers, underscores between digits (`1_000`) and `inf` for `NUMERIC`. An integer whose digits overflow before a later syntax error is 22003, as in PostgreSQL. A float parameter also takes hexadecimal floats (`0x1.8p1`). `'NaN'::numeric` and `'Infinity'::numeric`, which were refused as unsupported (0A000), now work. A statement whose placeholders skip a number (`SELECT $2::int`) now fails with 42P18 ("could not determine data type of parameter $1"); it used to bind `$1`as text and then refuse its value with 22023.`real + integer`, and `-`, `*`and`/`, is now double precision, as PostgreSQL resolves it, instead of real. A real operand beside a double precision is exact. A real parameter is rounded once from its text, as PostgreSQL's `strtof`rounds it:`'16777217.000000001'`is 16777218, not 16777216, and`'3.4028235677973366e38'`is the largest real instead of 22003. A JavaScript`bigint` bound to a real or double precision parameter is its text (`5n`is 5), and`NaN`, `Infinity`and`-Infinity`bound to a`NUMERIC`parameter are`NaN` and ±`Infinity`; they used to fail with 22023. A quoted `NUMERIC` constant (`'…'::numeric`) or a parameter outside `NUMERIC`'s range (a scale past 16,383, or more than 131,072 digits before the point) fails with 22003 ("value overflows numeric format"). A constant used to keep a wrong value instead: `'1e-65536'`and`1e-65536` were 1. A zero takes any exponent (`'0e200000'` is 0). Six differences remain:

- A JavaScript `number` past 2^53 bound to a `bigint` parameter is still refused with 22023, because it was already rounded.
- A JavaScript `-0` bound to a float parameter keeps its sign. PostgreSQL receives `String(-0)`, which is `"0"`.
- A placeholder that a statement names but never gives a type, as in `SELECT $1 IS NULL`, is text. PostgreSQL refuses it with 42P18.
- A `NUMERIC` exponent past 1,073,741,823, or a `0x`, `0o` or `0b` integer of more than 131,072 decimal digits, followed by other characters (`'1e1073741824x'`) is 22P02. PostgreSQL reports the overflow first (22003).
- An unquoted numeric literal of more than 100,000 digits, or with an exponent past 100,000, fails with 42601, as before. PostgreSQL answers `SELECT 0e200000` with 0, `SELECT 1e131071` with its value, and `SELECT 1e1073741823` with 22003.
- A boolean parameter still refuses text and numbers with 22023 (`$1::boolean` with `'true'` or `1`). A date parameter still refuses numbers with 22023 (`$1::date` with `20261203`). PostgreSQL reads their text.

The 1.0 rebuild reports SQLSTATE 22007 for malformed `DATE`, `TIMESTAMP`, and `TIMESTAMPTZ` parameter text. The message names the type and quotes the input as PostgreSQL receives it in UTF-8. This changes the syntax error only. `TIME` parameters are still unsupported.

Released 0.x behavior is unchanged; no stored-format change or migration is required.
