/** Declared reach states for next/write campaigns. */

/** next/write/index-check.test.ts: the indexes compared with their rows, and how. */
export const INDEX_CHECK_REACH = [
  "a sound index",
  "missing entries",
  "orphan entries",
  "entries of deleted rows",
  "over 1,000 rows in flushed groups",
  "rows in memtables",
  "a null in a later key column",
  "in order, nothing written",
  "sorted in pieces",
  "pieces merged",
  "damage of both kinds, sorted in pieces",
] as const;

/** next/write/key-delta-batch.test.ts: what a batch of delta entries met. */
export const KEY_DELTA_BATCH_REACH = [
  "key already there",
  "key twice in a batch",
  "skipped entry",
  "keys after all others",
  "refused partway",
  "popped after a batch",
] as const;

/** next/write/key-sort.test.ts: what the prefix sort met. */
export const KEY_SORT_REACH = [
  "tie past the first digit",
  "one key a prefix of another",
  "trailing zero bytes",
  "many keys apart in trailing zeros alone",
  "small run",
] as const;

/** Reset refusal must see every legacy marker and both OPFS capability states. */
export const DIRECTORY_REFUSAL_REACH = [
  "old development root refused",
  "old development writer refused",
  "payload bytes unchanged",
  "native refusal before fencing",
  "zero native writes",
  "entire native image unchanged",
  "packed-0",
  "packed-4095",
  "packed-4099",
] as const;

export const WIDE_KEY_BATCH_STATES = [
  "wide insert slices",
  "wide sparse selected offsets",
  "wide dense offsets",
  "wide backfill slices",
  "wide backfill visible before replay",
  "wide replay tail",
  "wide conflict tail",
  "wide update tail",
  "wide delete tail",
  "wide thirty-two MiB",
  "wide sixty-four MiB",
  "wide scalar provenance",
  "wide one-twenty-eight MiB",
  "wide tuple provenance",
] as const;

export const CATALOG_RUN_LIMIT_STATES = [
  "catalog capacity refusal",
  "intact capacity continues",
  "refused open retries",
] as const;

export const LONG_KEY_ACTION_STATES = [
  "pending byte freeze",
  "byte freeze rollback",
  "byte freeze savepoint",
  "bounded overflow drain",
  "thirty-two MiB flush",
  "sixty-four MiB flush",
  "forward planned",
  "reverse planned",
  "future width at fixed admission",
  "automatic overflow selection",
  "NUL published key",
  "invalid support rekey",
  "selective durable fallback",
  "fallback allocation cleanup",
  "foreign cascade",
  "foreign restrict",
  "foreign set null",
  "pre-full pending pressure",
  "wide ingress at thirty-two MiB",
  "whole wide ingress below cap",
  "escaped key expansion at admission",
] as const;

export const OVERFLOW_PUBLICATION_STATES = [
  "hundreds of retained summaries",
  "maximum text pieces",
  "other piece widths",
  "thirty-two inputs",
  "other input counts",
  "thirty-two MiB cap",
  "sixty-four MiB cap",
  "before data flush",
  "before root write",
  "before root truncate",
  "before root flush",
  "recovered retry continues",
  "independent current openers",
] as const;

export const OVERFLOW_INTEGRITY_STATES = [
  "minimum contradiction",
  "maximum contradiction",
  "capacity outside data",
  "cross-extent refusal",
  "unknown run version",
  "shared-prefix corruption",
  "different-prefix corruption",
  "checksummed future directory",
  "native payload CRC",
] as const;

export const OVERFLOW_ROOT_STATES = [
  "ordinary point reads",
  "admitted ascending",
  "admitted descending",
  "allocation-free planning",
  "published overflow root",
  "old snapshot after publication",
  "durable reopen",
  "continued writes",
  "shipped UTF16 maximum",
  "other key lengths",
] as const;

export const OVERFLOW_SUMMARY_STATES = [
  "bounded native summaries",
  "crossed partition boundary",
  "full-key Bloom",
  "supplied hashes",
  "computed hashes",
  "multiple chunks",
  "single chunk",
  "ascending",
  "descending",
  "prefix ties retained",
  "pending heads",
  "range bounds and skip",
  "fan in eight",
  "other fan in",
  "hot overflow partitions",
] as const;

export const MERGE_STOP_STATES = [
  "slice callback",
  "no entries after stop",
  "working charge returned",
  "single entry slice",
  "partial block slice",
  "clock chunk slice",
] as const;

export const OVERFLOW_READER_STATES = [
  "point reads",
  "missing shared prefix",
  "cursor drain",
  "ascending",
  "descending",
  "prefix seek",
  "mixed inline blocks",
  "cached reads",
  "cold reads",
  "multi chunk",
  "single chunk",
  "equal prefixes full comparison",
  "wide row ids",
  "read failure",
  "retry",
  "unknown directory version",
  "corrupt descriptor",
  "capacity refusal",
  "cancellation",
  "split merge",
  "owned merge heads",
  "fan in 32",
  "other fan in",
  "hot key crosses fences",
  "close during read",
  "cancel during read",
  "interleaved readers",
  "native precharge",
  "metadata precharge",
  "invalid entry count",
  "shipped key maximum",
  "exact inline prefix",
] as const;

export const OVERFLOW_WRITER_STATES = [
  "wide row identifiers",
  "interleaved scratch",
  "bulk supplied hashes",
  "bounded root round trip",
  "payload failed",
  "directory failed",
  "block failed",
  "tail failed",
  "credit failed",
  "native failed",
  "construct failed",
  "write failed",
  "finish failed",
  "waiting before encoder",
  "cancelled admission",
  "resumed admission",
  "extended blocks",
  "inline blocks",
  "mixed blocks",
  "funded until consumed",
  "borrowed input",
  "copied input",
  "bottom tombstones",
  "retained tombstones",
  "acknowledged buffers detached",
  "shipped maximum",
  "multiple payload chunks",
  "empty output",
  "bounded budget",
  "clean failure retry",
] as const;

export const WRITE_MERGE_SUMMARY_PRESSURE_STATES = [
  "other pinned bytes retained",
  "unwound before wait",
  "waiting at barrier",
  "cancelled without retry",
  "resumed same split policy",
] as const;

export const WRITE_MERGE_KEY_LIMIT_STATES = [
  "ordinary typed refusal",
  "bulk typed refusal",
  "four KiB refusal",
  "refusal cleanup",
] as const;

/** Completed merge pieces leave reusable working credit but remain funded until publication. */
export const WRITE_MERGE_SUMMARY_STATES = [
  "fan one",
  "fan thirty two",
  "intermediate fan",
  "hundreds of pieces",
  "thousands of pieces",
  "exact two KiB keys",
  "small cap",
  "fund before refund",
  "failure after funding",
  "retry after failure",
  "retained output owned",
  "output consumed",
] as const;

/** Default split metadata must finish within prepaid credit, without a copied-output peak. */
export const WRITE_MERGE_FINISH_STATES = [
  "borrowed keys",
  "copied keys",
  "other minimum held",
  "charged metadata handoff",
  "default split boundary",
  "near private allowance",
  "completed finish",
  "abort after transfer",
  "no credit refusal",
] as const;

/** Storage borrows emitted parts until append settles, including its failure path. */
export const WRITE_RUN_OUTPUT_STATES = [
  "append failure",
  "append acknowledgement",
  "boundary ownership",
  "abort or publication cleanup",
] as const;

/** Native run capacities are prepaid and ownership survives delivery, abort and retry. */
export const WRITE_RUN_ACCOUNTING_STATES = [
  "bulk",
  "ordinary",
  "budget denial",
  "native failure",
  "constructor refund",
  "drain rejection",
  "abort",
  "retry",
  "retained output",
  "consumed output",
  "bloom partition",
  "bounded stream",
  "acknowledged consumption",
  "pressure wait",
  "pressure cancellation",
  "pressure resume",
] as const;

/** Bulk sealed blocks preserve the ordinary run encoder's complete native output. */
export const WRITE_DIRECT_RUN_STATES = [
  "single",
  "unordered",
  "chains",
  "filter",
  "partition",
  "long",
  "empty key",
  "wide row id",
  "two-byte length",
  "batch callback",
  "per-row fallback",
  "mixed widths",
  "partial fallback",
  "filtered batch",
  "implicit order batch",
  "permuted order batch",
] as const;

/** Batched normalized-key admission checks unsigned payloads and the prior arena boundary. */
export const WRITE_KEY_BATCH_PROOF_STATES = [
  "ordered batch",
  "one boundary",
  "batch fallback",
  "unsigned payload",
  "signed boundary",
  "boundary rejection",
] as const;

/** Retained key-slot order proofs survive ties, disorder, chains and rollback. */
export const WRITE_KEY_ORDER_PROOF_STATES = [
  "ascending",
  "descending",
  "late disorder",
  "prefix ties",
  "empty and zero extension",
  "rollback",
  "duplicates",
  "zero workspace",
  "byte fallback",
] as const;

/** Rollback must not revive a memtable whose frozen rows a publication owns. */
export const WRITE_FREEZE_ROLLBACK_STATES = [
  "memory",
  "indexeddb",
  "failed statement rollback",
  "successful statement rollback",
  "flush owns partially full input",
  "one later row",
  "two later rows",
  "secondary index checked",
  "primary only",
  "publication retains later rows",
  "durable reopen",
] as const;

export const FLUSH_ROLLBACK_REACH = [
  "flush held before publication",
  "rollback removes the new tail",
  "later committed row survives publication and reopen",
] as const;

/** Seed598's real loads keep idle ordinary estimates while free-map mutation completes. */
export const FREE_MAP_PRESSURE_REACH = [
  "memory",
  "indexeddb",
  "startup returned",
  "startup retained",
  "one byte ordinary headroom",
  "caller loan held",
  "real merge completed",
  "abort completed",
  "durable reopen and audit",
  "closed without charge",
] as const;

/** Publication-stable memory provider, independently bounded before value I/O. */
export const MEMORY_READ_BOUND_STATES = [
  "single-slot wide resident",
  "single-slot wide repointed",
  "exact int128 to wide repro",
  "consumed before publication",
  "resumed after publication",
  "multi blob resumed",
  "retain pin during read",
  "release pin after read",
  "wide decimal destination",
  "native decimal destination",
  "decimal destination repointed",
  "decimal destination resident",
  "negative destination coefficient",
  "nullable decimal destination",
  "decimal capacity continuation",
  "wide destination independently charged",
  "text",
  "bytes",
  "json",
  "array",
  "int64",
  "decimal",
  "interval",
  "float64",
  "uuid",
  "resident",
  "repointed",
  "lazy root",
  "invisible suffix",
  "no sizing borrow",
  "byte prefix",
  "row prefix",
  "oversized row",
  "multi blob",
  "mixed columns",
  "deletions",
  "recovered",
  "precharged native copy",
  "staged",
  "frozen",
  "task clock",
  "resident run rows",
  "resident run rows from a start row",
  "resident run bytes",
  "resident run bytes at the bound",
  "resident runs end at a refused row",
  "value past run bytes",
  "oversized after narrow resident row",
  "published between runs",
  "cancel between runs",
  "release between runs",
  "cancel chunk",
  "release chunk",
  "cancel sizing",
  "release sizing",
] as const;

/** Rolled-back staging cannot survive in a table retained by a held catalog checkpoint. */
export const STAGING_DROP_RETIREMENT_REACH = [
  "sim",
  "memory",
  "rollback",
  "held build",
  "dropped table retained",
  "exact retained root",
  "reopen",
] as const;

/** Run Bloom arithmetic preserves the stored probes across bitmap sizes and unsigned hashes. */
export const RUN_BLOOM_STEP_STATES = [
  "minimum bitmap",
  "rounded bitmap",
  "unsigned high hash",
  "wrapped step",
] as const;

/** Feasible durable writes under small caps must share idle holdings with maintenance. */
export const WRITE_LOW_CAP_STATES = [
  "memory",
  "indexeddb",
  "startup returned",
  "startup retained",
  "active progress loan",
  "idle estimate headroom",
  "merge transfers idle row credit under global pressure",
  "merge completed",
  "metadata grew under pressure",
  "durable reopen",
  "allocated write above minimum",
  "commit buffers independently charged",
] as const;

/** Low-cap commit encoding owns a bounded, independently counted set of actual buffers. */
export const WRITE_COMMIT_BUFFER_STATES = [
  "request metadata",
  "value over 64 KiB",
  "memory",
  "indexeddb",
  "catalog and rows together",
  "streamed body",
  "single-buffer body",
  "strict",
  "relaxed",
  "durable reopen",
  "ownership released once",
  "streamed catalog and bigint tags",
  "observed constructor precharge",
  "production constructor precharge",
] as const;

/** Physical power loss at multipart prefixes and the complete but unacknowledged body. */
export const WRITE_STREAM_CRASH_STATES = [
  "strict",
  "relaxed",
  "prefix",
  "complete",
  "retry and reopen",
] as const;

/** Bounded canonical row-id ordering of a large deletion body. */
export const WRITE_DELETE_STREAM_STATES = [
  "reverse",
  "zigzag",
  "charged order loan",
  "bounded rank walk",
  "empty after reopen",
] as const;

/** The bounded byte sink preserves all supported frame-column representations. */
export const WRITE_COLUMN_WINDOW_STATES = [
  "bool",
  "f32",
  "f64",
  "int64",
  "decimal64",
  "decimal128",
  "fixed16",
  "interval",
  "short range",
  "long range",
  "signaling f32",
] as const;

/** String metadata uses owned UTF-8 storage or bounded streaming before stringification. */
export const WRITE_REQUEST_BUFFER_STATES = [
  "streamed metadata",
  "single-buffer metadata",
  "sequence UTF-8",
  "no unowned string buffer",
] as const;

/** One oversized input call admits bounded pieces without changing statement atomicity. */
export const WRITE_BATCH_ADMISSION_STATES = [
  "memory",
  "indexeddb",
  "startup retained",
  "other live working memory",
  "oversized input",
  "staged within call",
  "durable reopen",
] as const;

/** Transient reader memory must delay metadata publication, never poison it. */
export const WRITE_METADATA_PRESSURE_STATES = [
  "idle forecasts donated before reader pressure",
  "memory",
  "indexeddb",
  "reader owns real bytes",
  "metadata waits",
  "reader released",
  "flush published",
  "staging published",
  "merge completed",
  "durable reopen",
] as const;

/** Key-index chain ordering: a popular non-unique key can fill the whole memtable. */
export const WRITE_HOT_KEY_STATES = [
  "ascending",
  "descending",
  "mixed",
  "row-id ties",
  "full memtable chain",
  "filtered chain",
  "task yields",
  "short traversals accumulate",
] as const;

/** Write rule 4: actual native capacities, overlap, refusal and suspension lifetimes. */
export const WRITE_DELTA_ACCOUNTING_STATES = [
  "constructor precharge",
  "initial constructor failure",
  "order buffer",
  "implicit ordered traversal",
  "chain growth overlap",
  "full memtable",
  "visitor failure",
  "range cache",
  "range replacement overlap",
  "denial before allocation",
  "retained growth overlap",
  "constructor failure refund",
  "last entry array failure",
  "last key array failure",
  "release while suspended",
  "publication workspace pressure",
] as const;

/** An unfunded nonempty range is unknown, never evidence that a layer is empty. */
export const WRITE_RANGE_PRESSURE_STATES = [
  "memory",
  "indexeddb",
  "single row",
  "batch rows",
  "single conflict",
  "batch conflict",
  "accepted fresh keys",
  "nonempty range unavailable",
  "publication",
  "durable reopen",
] as const;

/** A completed asynchronous read must advance rather than require a synchronous cache replay. */
export const WRITE_ASYNC_PROBE_STATES = [
  "memory",
  "indexeddb",
  "unique",
  "nonunique",
  "asynchronous metadata",
  "asynchronous blocks",
  "output continuation",
  "older pin",
  "visible delete",
] as const;

/** A pending tombstone does not name a durable frame, even when its memtable's rows are committed. */
export const WRITE_PENDING_FLUSH_STATES = [
  "earlier statement",
  "same statement",
  "memory",
  "indexeddb",
  "frozen committed rows with pending tombstone",
  "rollback",
  "commit",
  "publication and reopen",
  "close settles",
] as const;

/** Streaming index ranges preserve the pinned view while visiting only demanded output. */
export const WRITE_STREAM_RANGE_STATES = [
  "memory",
  "32 MiB cap",
  "64 MiB cap",
  "indexeddb",
  "ascending",
  "descending",
  "unique",
  "nonunique",
  "hot nonunique",
  "memtable input",
  "stored input",
  "staged input",
  "bounded range",
  "empty range",
  "output continuation",
  "earlier statement",
  "own writes invisible",
  "older pin",
  "committed delete",
] as const;

/** Maintained order survives growth and rollback while a cursor keeps its position. */
export const WRITE_STREAM_DELTA_STATES = [
  "ordered inserts",
  "unordered pending inserts",
  "leaf-sized tail",
  "arena growth",
  "ascending",
  "descending",
  "rollback while pinned",
  "resume after mutation",
  "invisible tail",
] as const;

/** Reverse run traversal handles the existing interleaved blocks and Bloom partitions. */
export const WRITE_RANGE_DIRECTORY_STATES = [
  "asynchronous metadata",
  "cached metadata",
  "one hot key",
  "distinct keys",
  "ascending",
  "descending",
  "crossed Bloom boundaries",
  "bounded prefix seek",
] as const;

/** New ordered-leaf buffers must not bypass the memtable's native-capacity ownership. */
export const WRITE_STREAM_ORDER_STATES = [
  "denied before constructor",
  "funded retry",
  "native allocation witness",
  "constructor failure refund",
  "release once",
] as const;

/** An allocation failure after a key prefix cannot leave index effects of aborted rows. */
export const WRITE_PARTIAL_DELTA_STATES = [
  "memory",
  "insert prefix",
  "delete prefix",
  "indexeddb",
  "primary",
  "unique",
  "nonunique",
  "native failure",
  "budget denial",
  "partial key prefix",
  "all deltas rolled back",
  "retry accepted",
  "durable reopen",
] as const;

/** Cursor state is bounded by run count; shared cold indexes are separately governed. */
export const WRITE_RANGE_CARDINALITY_STATES = [
  "1024 keys",
  "16384 keys",
  "131072 keys",
  "governor eviction",
  "shared precharged index",
  "cold all asc",
  "warm all asc",
  "cold all desc",
  "warm all desc",
  "cold bounded asc",
  "warm bounded asc",
  "cold bounded desc",
  "warm bounded desc",
] as const;

/** Cold fills share one governed descriptor; cancellation and refusal preserve other users. */
export const WRITE_RANGE_NAVIGATION_STATES = [
  "concurrent followers",
  "follower cancellation",
  "owner cancellation retry",
  "resumed partial fill",
  "timer during cold fill",
  "released I/O holds",
  "shared ready descriptor",
  "optional cache refusal",
  "pressure descending",
  "pressure ascending",
] as const;

export const WRITE_PRIVATE_MINIMUM_STATES = [
  "memory",
  "indexeddb",
  "32 MiB",
  "48 MiB",
  "64 MiB",
  "two input policy",
  "three input policy",
  "merge debt prepared",
  "protected holder owns real bytes",
  "merge progressed while holder retained",
  "complete current snapshot",
  "durable reopen",
  "all credit returned",
  "declared metadata window after reclaim",
] as const;

/** An admitted writer funds one bounded step without taking another execution's minimum. */
export const WRITE_CREDIT_STATES = [
  "atomic owner admitted",
  "merge while protected holder retained",
  "idle row credit transferred",
  "merge credit reused",
  "metadata step retained and returned",
  "all accounts returned once",
  "growth waits on real retained bytes",
  "operation cancellation",
  "owner cancellation",
] as const;

/** Publication-minimum navigation shares the task clock and closes its retained state once. */
export const WRITE_MINIMUM_CLOCK_STATES = [
  "task turn during cumulative small tables",
  "close drains sliced state pin",
  "shared clock due repeatedly",
  "all state credit returned",
] as const;

/** Rollback discards staged rows while preserving unrelated, sequence-qualified index entries. */
export const WRITE_STAGED_RESIDUAL_STATES = [
  "memory",
  "sim",
  "indexeddb",
  "transaction",
  "statement",
  "savepoint",
  "none",
  "unique",
  "nonunique",
  "earlier pending delete",
  "committed delete only",
  "snapshot before delete",
  "snapshot after delete",
  "held residual flush",
  "unheld residual flush",
  "merges",
  "no merges",
  "residual staged",
  "pending residual waits for commit",
  "residual flush blocked",
  "deleted key reused",
  "reopened",
] as const;

/** A cancelled build still belongs to catalog prefixes before its DROP checkpoint. */
export const WRITE_CATALOG_DROP_STATES = [
  "32 MiB owner cap",
  "memory",
  "sim",
  "indexeddb",
  "empty cancelled build",
  "nonempty cancelled build",
  "single cancellation",
  "multiple cancellations",
  "later table creation",
  "existing blocker table",
  "reverse drop order",
  "creation drop order",
  "interrupted publication",
  "ordinary publication",
  "catalog prefix checked",
  "checkpoint retreats before cancelled CREATE",
  "build records charged and returned",
  "atomic create drop replay",
  "historical backfill stored",
  "historical empty index stored",
  "replay uncheckpointed drop",
  "continued durable writes",
  "replacement after reopen",
  "durable reopen",
  "all credit returned",
] as const;

/** Partial directory pages amortize singleton appends without losing rows or ownership. */
export const DIRECTORY_APPEND_REACH = [
  "variable batches",
  "multi-group flush",
  "mixed mutations",
  "bounded tail after mutation",
  "carry over earlier deletion",
  "amortized mixed encoding",
  "singleton append",
  "geometric tail",
  "changed page",
  "exact extent ownership",
  "reopen preserves rows",
  "exact cleanup",
] as const;

/** Physical publication edges, recovery/continuation and competing openers. */
export const DIRECTORY_TRANSITION_REACH = [
  "packed normalization",
  "full carry",
  "partial edit",
  "shared carry",
  "page written",
  "index written",
  "data flushed",
  "root written",
  "root truncated",
  "root flushed",
  "acknowledged values recovered",
  "interrupted current writer",
  "concurrent current owner",
  "damaged page refused",
  "damaged index refused",
  "damage refused by current",
] as const;

/** A released write column is reusable only after its last reader gives it back. */
export const WRITE_COLUMN_POOL_STATES = [
  "memory",
  "indexeddb",
  "rollback after reuse",
  "backing buffer reused",
  "null to valid",
  "reopen",
  "zero final charge",
] as const;

/** Row assembly can suspend with resident sources beside stored rows. */
export const WRITE_ROW_BORROW_STATES = [
  "resident first",
  "stored first",
  "success",
  "async error",
  "sync error",
  "released after suspension",
] as const;

/** Cached write hashes retain both canonical seeds through ownership and run publication. */
export const WRITE_KEY_HASH_REACH = [
  "first hash collision",
  "empty",
  "five bytes",
  "stripes",
  "long key",
  "high bytes",
  "shifted range",
  "growth",
  "rollback and reinsert",
  "identical run bytes",
  "released charge",
] as const;

/** Ingress hashing must not be repeated by table insertion after a probe. */
export const WRITE_KEY_HASH_ONCE_REACH = [
  "one key",
  "many keys",
  "shifted range",
  "duplicate keys",
] as const;

/** Physical row ranges must preserve the existing selected-row write contract. */
export const WRITE_ROW_PLAN_REACH = [
  "range",
  "selected",
  "nullable",
  "dictionary",
  "constant",
  "empty",
  "admission boundary",
  "written selection",
  "producer reused",
  "primary keys",
  "reopen",
  "inactive null",
  "NOT NULL refusal",
  "secondary null omission",
] as const;

/** The owner prepays one bounded row-plan record through admission, settlement and close. */
export const WRITE_ROW_PLAN_ACCOUNTING_REACH = [
  "range",
  "selected",
  "single chunk",
  "multiple chunks",
  "success",
  "error",
  "cancel",
  "sync error",
  "paid after settlement",
  "released on close",
] as const;

/** Visibility-safe cursor OFFSET without a planner route. */
export const WRITE_RANGE_SKIP_REACH = [
  "asc",
  "desc",
  "zero",
  "repeated skip",
  "end",
  "past end",
  "stored",
  "memtable",
  "insert",
  "delete",
  "update",
  "other staged rows",
  "old pin",
  "own earlier statement",
  "rollback",
  "disjoint blocks",
  "whole run count",
  "fixed page counts",
  "pending commit while pinned",
  "fixed page counts generated",
  "reverse insertion",
  "descending multiple pages",
  "int32 key",
  "int64 key",
  "fixed-width int32",
  "fixed-width int64",
  "fixed-width composite",
  "fixed-width every fixed kind",
  "fixed-width text",
  "bounded staged run",
  "read own duplicate primary",
  "read own duplicate secondary",
  "read own duplicate skipped over",
  "read own duplicate reached by next",
  "fixed page counts int64",
] as const;

/** Admitted index ranges: publication, traversal, cancellation and atomic query admission. */
export const WRITE_RANGE_ADMISSION_STATES = [
  "asc",
  "desc",
  "publication",
  "next",
  "skip",
  "cancel",
  "close",
  "concurrent",
] as const;

/** Large-key cursor admission across publication before and during traversal. */
export const WRITE_RANGE_ADMISSION_HISTORY_STATES = [
  "asc",
  "desc",
  "large text keys",
  "multiple memtables",
  "publication before open",
  "publication during iteration",
  "large text publication during iteration",
  "next",
  "skip after next",
] as const;

export const SNAPSHOT_EXPORT_REACH = [
  "deleted rows",
  "all live",
  "resident",
  "persisted",
  "repoint",
  "during export",
  "quota",
  "cancel",
] as const;

export const SNAPSHOT_PHYSICAL_REACH = [
  "bool",
  "i32",
  "f32",
  "f64",
  "int64",
  "interval",
  "decimal",
  "fixed16",
] as const;

export const SNAPSHOT_EXPORT_LIFETIME_REACH = [
  "one persisted group",
  "many persisted groups",
  "stalled producer cancelled",
  "stalled",
  "throws",
  "rejects",
] as const;

export const SNAPSHOT_SOURCE_REACH = [
  "resident vector",
  "published constant page",
  "published dictionary page",
  "array byte equality",
] as const;

/** MCAT fields must carry exact values and distinguish corruption from future semantics. */
export const CATALOG_RECORD_REACH = [
  "record round trip",
  "single charged output",
  "exact bigint",
  "unknown optional read only",
  "unknown optional writer refused",
  "unknown required refused",
  "truncated refused",
  "duplicate/out-of-order refused",
  "small field id",
  "wide field id",
  "maximum field id",
  "reserved field flags refused",
] as const;

export const CATALOG_STORAGE_REACH = [
  "exact catalog values",
  "bounded workspace",
  "actual data pages",
  "cancelled iterator cleanup",
  "zero resources",
] as const;

export const CATALOG_STORAGE_FAULT_REACH = [
  "data write cutoff",
  "index write cutoff",
  "old root unchanged",
  "writer aborted",
  "zero temporary allocations",
] as const;

export const CATALOG_STREAM_REACH = [
  "empty catalog",
  "multiple tables",
  "WAL exact round trip",
  "one owned record",
  "future version refused",
  "flags refused",
  "truncation refused",
  "zero buffers",
] as const;

export const CATALOG_FRAGMENT_REACH = [
  "single-byte fragments",
  "multiple-byte fragments",
  "empty fragments",
  "exact descriptors",
  "iterator closed",
  "cancellation",
  "zero buffers",
] as const;

export const CATALOG_NATIVE_REACH = [
  "WAL replay exact",
  "native checkpoint exact",
  "continued writes exact",
  "single data page",
  "multiple data pages",
  "quoted UTF8 identifiers",
  "exact sequence config",
  "zero resources",
] as const;

export const CATALOG_GRAPH_REACH = [
  "counter rewind",
  "duplicate columns",
  "dangling index",
  "dangling foreign key",
  "dangling identity",
  "relation name collision",
  "dangling primary key",
  "duplicate enum labels",
] as const;

export const CATALOG_LOG_SHAPE_REACH = [
  "createFts",
  "upsertFts",
  "dropFts",
  "createTrigger",
  "dropTrigger",
  "alterTable",
  "createTable",
  "dropTable",
  "createIndex",
  "invalidateIndex",
  "dropIndex",
  "putSequence",
  "dropSequence",
  "createView",
  "replaceView",
  "dropView",
  "createType",
  "dropType",
  "truncateTable",
  "missing required field",
  "contradictory field",
] as const;

export const CATALOG_RECYCLE_REACH = [
  "publish-held sequence reservation",
  "deferral observed",
  "reserved values durable",
] as const;

export const CATALOG_INVARIANT_REACH = [
  "enum missing labels",
  "enum empty labels",
  "missing vector huge length",
  "missing vector short data",
  "declared mismatch",
  "physical wrong conditional field",
  "physical missing width",
  "decimal missing precision",
  "vector wrong layout",
  "support wrong columns",
  "missing support",
  "parent key type",
  "short validity",
  "array missing element",
] as const;

export const CATALOG_INFORMATIONAL_REACH = ["sim", "memory", "checkpoint", "WAL only"] as const;

export const CATALOG_WAL_VERSION_REACH = [
  "sim",
  "memory",
  "live-assigned version gap preserved",
  "bad predecessor refused",
  "no earlier row effect applied",
] as const;

export const CATALOG_MISSING_REACH = [
  "bool",
  "i32",
  "f32",
  "f64",
  "int64",
  "fixed16",
  "interval",
  "decimal",
  "varlen",
  "safe",
  "int128",
  "wide",
  "per-value scale",
  "scale-only declaration",
  "native bytes",
  "length",
  "validity",
  "type",
  "conditional payload",
] as const;

export const CATALOG_NULL_DECIMAL_REACH = [
  "live special refused",
  "live scale refused",
  "live value",
  "NULL payload ignored",
  "scale zero",
  "scale boundary",
] as const;

export const CATALOG_SAFE_VALUES_REACH = [
  "int64",
  "time",
  "timestamp",
  "timestamptz",
  "interval",
  "decimal",
  "exact live",
  "NULL ignored",
  "invalid live refused",
  "NaN",
  "infinity",
  "negative zero",
  "fraction",
  "unsafe integer",
] as const;

export const CATALOG_RESERVATION_REACH = [
  "reserved reader refused",
  "fts 8",
  "fts 9",
  "fts 10",
  "optional",
  "required",
  "optional reader tolerated",
  "optional writer refused",
] as const;

export const FTS_CATALOG_REACH = [
  "WAL",
  "native pages",
  "fragmented stream",
  "portable definitions",
  "stable IDs",
  "drop table",
  "stale WAL",
  "invalid binding",
  "unknown semantics",
  "optional reader tolerated",
  "optional writer refused",
  "drained",
] as const;

export const FTS_CATALOG_FEATURE_REACH = [
  "duplicate supported",
  "out of order",
  "future typed",
] as const;

/** `next/write/metadata-steps.test.ts`: work that finds out step by step how much metadata it needs. */
export const METADATA_STEPS_REACH = [
  "hundreds of steps from the writer's own unused memory beside a waiting read",
  "hundreds of steps from free memory",
  "hundreds of steps that need all the free memory beside a waiting read",
  "no memory but what another holder gives back",
] as const;

/** next/write/commit-beside-flush.test.ts: a commit while a flush's metadata growth waits. */
export const COMMIT_BESIDE_FLUSH_REACH = [
  "together above the cap",
  "together within the cap",
  "the flush above the cap beside the transaction",
  "the flush had been funded in part",
] as const;

export const CATALOG_RELATIONSHIPS_REACH = [
  "dangling column",
  "generated self",
  "default column",
  "identity default",
  "closed set",
  "named type",
  "view column",
  "view cycle",
  "view outputs",
  "ordered dependencies",
  "identity owner",
] as const;

export const CATALOG_SEMANTIC_FIELDS_REACH = [
  "managed",
  "typeId",
  "allowedValues",
  "defaultDependencies",
  "generatedDependencies",
  "autoIncrement",
  "identityAlways",
  "directions",
  "indexManaged",
  "indexNulls",
  "dependencies",
  "outputs",
  "viewDependencies",
  "viewSourceSchemas",
  "expressionTypes",
  "downgrade refused",
] as const;

export const TRIGGER_WIRE_REACH = [
  "reserved refused",
  "required refused",
  "optional reader tolerated",
  "optional writer refused",
  "dialect refused",
  "source refused",
  "insert",
  "update",
  "delete",
  "before",
  "after",
  "one body",
  "many bodies",
  "plain name",
  "UTF8 name",
] as const;

export const CATALOG_INFORMATIONAL_WIRE_REACH = [
  "missing both",
  "missing table",
  "missing columns",
  "wrong arity",
  "empty label",
  "required flags10 and11",
  "scalar",
  "composite",
] as const;

export const CATALOG_DEFAULT_WIRE_REACH = [
  "unknown tag",
  "SQL absent",
  "source type mismatch",
  "nonfinite",
  "invalid datetime",
  "unclosed text",
  "noncanonical boolean",
  "generated default",
  "noncanonical number",
  "literal NULL",
  "field16 required",
] as const;

export const CATALOG_BACKFILL_SIGN_REACH = [
  "int32",
  "int64",
  "false sign",
  "missing absent",
  "missing NULL",
  "nonzero value",
  "noninteger type",
  "required flag",
  "downgrade refused",
] as const;

export const CATALOG_CAPABILITIES_REACH = [
  "optional field",
  "required field",
  "unknown flags",
  "duplicate field",
  "out-of-order field",
  "unknown feature",
  "duplicate feature",
  "out-of-order feature",
  "feature disagreement",
  "unknown family",
  "record version",
  "stream version",
  "expression dialect",
  "semantic downgrade",
  "section order",
  "optional reader tolerated",
  "inspection cannot rewrite",
  "metadata",
  "nested counters",
  "nested physical",
  "fragment cleanup",
] as const;

export const CATALOG_SEMANTIC_CAPABILITIES_REACH = [
  "integer width",
  "decimal bounds",
  "array/JSON mode",
  "text bounds",
  "timestamp mode",
  "declared integer",
  "declared domain",
  "declared text/enum",
  "vector payload",
  "integer payload",
  "index state",
  "WAL operand",
] as const;

export const CATALOG_CAPABILITY_OPEN_REACH = [
  "optional field",
  "required field",
  "unknown flags",
  "duplicate field",
  "out-of-order field",
  "unknown feature",
  "duplicate feature",
  "out-of-order feature",
  "feature disagreement",
  "unknown family",
  "record version",
  "stream version",
  "expression dialect",
  "semantic downgrade",
  "section order",
  "both root slots unchanged",
  "WAL header and tail unchanged",
  "no native writer",
  "retry unchanged",
  "zero resources",
  "metadata",
  "nested counters",
  "nested physical",
] as const;

export const CATALOG_CAPABILITY_WAL_REACH = [
  "optional field",
  "required field",
  "unknown flags",
  "duplicate field",
  "out-of-order field",
  "top-level change",
  "nested view",
  "inspection cannot replay",
  "inspection cannot serialize",
] as const;

/** Inspection operands cannot pass through copying catalog planning/replay boundaries. */
export const CATALOG_INSPECTION_INPUT_REACH = [
  "createTable",
  "alterTable",
  "createIndex",
  "createSequence",
  "alterSequence",
  "createView",
  "replaceView",
  "createType",
  "createFts",
  "upsertFts",
  "createTrigger",
  "fresh replay wrapper",
  "source unchanged",
  "own",
  "inherited",
  "hidden inherited",
  "invalid root refuses",
] as const;

export const CATALOG_INSPECTION_NESTED_REACH = [
  "physical",
  "declared",
  "ftsConfig",
  "triggerBody",
  "viewOutput",
] as const;

export const CATALOG_WORK_REACH = [
  "shared DAG linear",
  "shared view operand",
  "late inspection refuses",
] as const;

/** FTS staging overlays must preserve native publication retirement bookkeeping. */
export const FTS_ROOT_TRACKING_REACH = ["FTS publication retires native staging"] as const;

/**
 * A staged directory of two or more pages (they share one extent) in each place its extents are
 * released: by the transaction's next staging, by its fold at commit, and by a fold after the
 * open replayed the commit (next/write/staged-generated.test.ts).
 */
export const STAGED_DIRECTORY_PAGES_REACH = [
  "multi-page staged directory",
  "multi-page directory restaged",
  "multi-page directory folded",
  "multi-page directory replayed",
] as const;

export const LOG_SEAL_REACH = [
  "allocation retirement",
  "synchronous fitting",
  "queue drain",
  "deferred recycle",
  "multipart",
  "one byte final body",
  "atomic LSN seal",
  "checked bytes",
  "charges drained",
] as const;

/** Native modification phases must retire producer credit before a writer can wait. */
export const WRITE_MERGE_RETIREMENT_REACH = [
  "queued reader",
  "dynamic working credit retired",
  "metadata while reader retained",
  "all credit returned",
] as const;

/** Single-row write coalescing must retain catalog boundaries, rollback and recovery. */
export const WRITE_ROW_UNDO_REACH = [
  "visible row shortcut",
  "new row classified",
  "coalesced append",
  "catalog boundary",
  "frozen memtable",
  "commit",
  "statement rollback",
  "transaction rollback",
  "reopen",
] as const;

export const PREPARED_ROW_CREDIT_REACH = [
  "other accounts own actual buffers",
  "one prepared slot",
  "owner close refuses live step",
  "reclaim keeps floor",
  "merge keeps floor",
  "metadata transfer keeps floor",
  "cancel before consumption",
  "native allocations survive reservation release",
  "idempotent retirement",
  "idle floor returned",
  "zero ownership",
] as const;

export const COMMAND_MAINTENANCE_WAIT_REACH = [
  "one native operation factory",
  "one completion observer",
  "cancelled listeners removed",
  "later command attaches",
  "one active waiter",
  "owner failure preserved",
  "owner completion preserved",
  "settled listener removed",
] as const;

export const STAGED_FRAGMENT_MAXIMA_REACH = [
  "stage",
  "flush",
  "one fragment",
  "multiple fragments",
  "over 64 fragments",
  "rollback",
  "fold committed rows",
  "hidden staging",
  "append after reopen",
  "zero charge",
] as const;

export const SNAPSHOT_LOAD_REACH = [
  "interrupted prefix",
  "old target intact",
  "retry complete",
  "native reopen",
  "continued writes",
  "quota safe",
] as const;

export const SNAPSHOT_LOAD_FAULT_REACH = [
  "quota",
  "before publication",
  "after publication",
  "cancel",
] as const;

export const SNAPSHOT_NATIVE_LAYOUT_REACH = [
  "sparse nulls",
  "all valid",
  "all scalar and byte layouts",
] as const;

export const SNAPSHOT_LOAD_OPEN_REACH = ["wait until discard", "wait until publication"] as const;

export const SNAPSHOT_CATALOG_REFUSAL_REACH = [
  "duplicate table name",
  "counter floor",
  "nextColumnId floor",
  "nextIndexId floor",
  "nextConstraintId floor",
  "nextSequenceId floor",
  "nextViewId floor",
  "nextTypeId floor",
  "nextFtsId floor",
  "nextTriggerId floor",
  "duplicate column id",
  "unsafe id",
  "unresolved reference",
  "unsupported check without validator",
  "unsupported non-text fts without renderer",
  "unsupported index type",
] as const;

export const SNAPSHOT_RETIREMENT_REACH = [
  "small old inventory",
  "large old inventory",
  "constant replacement workspace",
] as const;

export const SNAPSHOT_ADMISSION_REACH = [
  "unwind before wait",
  "cancel queued",
  "release and replay",
  "only above cap refused",
  "one shot via spool",
] as const;

export const SNAPSHOT_STRUCTURED_REACH = [
  "array version",
  "array element tag",
  "array dimensions",
  "array flags",
  "array dimension length",
  "array lower bound",
  "array element length",
  "array truncated element",
  "array null tail",
  "array boolean",
  "array decimal special",
  "array decimal scale",
  "array decimal overflow",
  "array unsupported element",
  "json grammar",
  "json utf8",
  "enum label",
  "text utf8",
  "text length",
  "text bom length",
  "jsonb nul",
  "jsonb high surrogate",
  "jsonb low surrogate",
  "jsonb surrogate mismatch",
  "jsonb exponent",
  "jsonb scale",
  "jsonb precision",
] as const;

export const SNAPSHOT_LOAD_ROOT_REACH = [
  "oversized native root",
  "same governor handoff",
  "zero after reopen",
] as const;

export const SNAPSHOT_JSON_SEMANTICS_REACH = [
  "plain JSON escapes",
  "surrogate across window",
  "surrogate pair across window",
  "JSONB exponent boundary",
  "JSONB scale boundary",
  "JSONB precision boundary",
  "long zero exponent",
] as const;

export const SNAPSHOT_SOURCE_STABILITY_REACH = [
  "valid archive",
  "single bit",
  "truncated",
  "spool",
  "stable retry",
] as const;

export const SNAPSHOT_SEQUENCE_CAPTURE_REACH = [
  "ascending",
  "descending",
  "cycling",
  "setval",
  "restored",
  "uninitialized",
  "read only",
  "checkpoint history preserved",
  "released",
  "denied",
] as const;

export const SNAPSHOT_CATALOG_SCOPE_REACH = [
  "bigint horizons",
  "typed missing",
  "logged typed lanes",
  "strict horizon count",
  "strict horizon id",
  "canonical decimal",
  "sequence reserved",
  "catalog reserved",
  "unknown version",
  "trailing bytes",
  "before first await",
  "continued sequence",
  "cancel release",
] as const;

export const SNAPSHOT_SEQUENCE_LOAD_REACH = [
  "owned identity",
  "ascending",
  "descending",
  "pin time",
  "continue writing",
  "reopen",
  "horizon refusal",
  "sequence counter floor",
  "sequence owner reference",
  "identity reference",
  "sequence name uniqueness",
] as const;

export const SNAPSHOT_INDEX_REACH = [
  "inline keys",
  "overflow keys",
  "multi block merge",
  "one run and group of all blocks",
  "native probes",
  "continue reopen",
  "null FK",
  "FK modes",
  "unique refusal",
  "FK refusal",
] as const;

export const SNAPSHOT_SORTED_MERGE_REACH = [
  "one piece",
  "many pieces",
  "ordered complete output",
  "blocked cancel",
  "no resident blooms",
  "fixed working bound",
] as const;

export const SNAPSHOT_INDEX_FAILURE_REACH = [
  "partial native output",
  "quota",
  "cancel",
  "old root and rows",
] as const;

export const SNAPSHOT_INDEX_SCOPE_REACH = [
  "invalid unique",
  "orphan primary",
  "scalar composite policy",
] as const;

export const SNAPSHOT_LONG_FK_REACH = [
  "long parent scalar",
  "invalid support retained",
  "FK actions retained",
  "continued FK enforcement",
] as const;

export const SNAPSHOT_INDEX_LEASE_REACH = [
  "real grant pressure",
  "unwind and replay",
  "one lease however wide",
  "zero after close",
] as const;

export const SNAPSHOT_SEQUENCE_DURABILITY_REACH = [
  "emitted ahead of durable",
  "durable ahead of emitted",
  "restored horizon",
  "ascending",
  "descending",
  "single emitted value",
  "multiple emitted values",
  "pin before await",
  "ordinary load nextval",
  "ordinary reopen nextval",
  "read only allocation",
  "charges released",
] as const;

export const SNAPSHOT_SEQUENCE_DROP_REACH = [
  "pending DROP in strict pin",
  "capture before await",
  "ordinary load advances past emitted",
  "ordinary reopen advances",
  "reclaimed after durability",
  "ascending",
  "descending",
  "one emission",
  "many emissions",
  "zero charges",
] as const;

export const STRUCTURED_PARTS_REACH = [
  "all array scalar kinds",
  "array NULL bitmap",
  "JSON",
  "JSONB",
  "internal corruption",
  "funding before producer",
  "cancellation releases producer",
  "borrowed parts copied before advance",
  "charges released",
  "large bounded bitmap",
] as const;

export const STRUCTURED_BOUNDARIES_REACH = [
  "JSONB surrogate and NUL boundaries",
  "JSONB integer precision boundary",
  "JSONB exponent boundary",
  "JSONB scale boundary",
  "JSON syntax boundaries",
  "array boolean boundaries",
  "array TIME lower and upper bounds",
  "array SMALLINT lower and upper bounds",
  "text code points and exact enum labels",
  "fatal UTF-8 in JSON and array text",
  "array NUMERIC scale and special boundaries",
  "array NUMERIC signed precision boundary",
  "array NUMERIC redundant sign extension",
  "borrowed fragments and zero remaining charge",
] as const;

export const SNAPSHOT_VALIDATOR_LEASE_REACH = [
  "fragmented accepted values",
  "fragmented refused values",
  "leases returned before grant close",
  "parser funded before producer entry",
  "cancel after lease acquisition",
] as const;

export const ROW_IDENTITIES_REACH = [
  "stable columns",
  "stable tombstone indexes",
  "older identified rows",
  "positional mismatch refused",
  "invalid version refused",
  "malformed IDs refused",
  "unknown flag refused",
] as const;

export const REPLAY_MAPPING_MEMORY_REACH = [
  "wide IDs",
  "small IDs",
  "stable identity reuse",
  "permuted layout reuse",
  "same version identity refusal",
  "independent memtable ownership",
  "pressure discards inactive cache",
  "catalog invalidation",
  "row ownership outlives cache",
  "zero retained",
] as const;

export const NATIVE_WRITE_GROWTH_REACH = [
  "other native accounts own real buffers",
  "unused working floors surrendered",
  "real competing buffers",
  "complete deficit after surrender",
  "task runs while growth waits",
  "rows",
  "metadata",
  "cancellation without competitor release",
  "owner cancellation without competitor release",
  "net new credit completes",
  "zero final charge",
] as const;

export const LIVE_PUBLICATION_REACH = [
  "catalog publication",
  "savepoint rollback",
  "transaction rollback",
  "explicit commit",
  "observer isolation",
  "zero charges",
] as const;

export const LIVE_KEY_STREAM_REACH = [
  "a large rekey",
  "a rekey rolled back",
  "a page that waits",
  "a reconnect",
  "keys that hold a reference",
] as const;

export const LIVE_OBSERVER_REENTRY_REACH = [
  "subscribe",
  "unsubscribe",
  "replace",
  "eligible frontier",
  "bounded replacement chain",
  "zero charges",
] as const;

export const LIVE_DISPATCH_REACH = [
  "writer released",
  "response available",
  "bounded coalescing",
  "uncommitted excluded",
  "borrow stable during callout",
  "zero charges",
] as const;

export const SNAPSHOT_SOURCE_CONTROL_REACH = [
  "close holds control",
  "concurrent closes wait",
  "closed source refuses reads",
  "release failure",
  "release success",
] as const;

/** A delayed flush must match its selected catalog before it contributes ownership. */
export const ROOT_SELECTION_DROP_REACH = [
  "sim",
  "memory",
  "indexeddb",
  "opfs",
  "drop before selection",
  "drop after selection",
  "all valid",
  "NULL payload",
  "sealed output exists",
  "missing target abandoned",
  "coherent older root kept",
  "older pin values",
  "no orphan writer",
  "exact native inventory",
  "reopen and keep writing",
  "zero final charge",
] as const;

export const NATIVE_WRITE_STEP_CREDIT_REACH = [
  "unchanged-floor transfer invalidates witness",
  "native funding restored after idle donation",
  "control charged before retention",
  "primary floor survives reclaim",
  "metadata and commit buffers once",
  "active merge once",
  "future merge forecast reclaimed",
  "stale witness rejected before allocation",
  "fresh boundary after invalidation",
  "zero ownership",
  "decrease invalidates for reclaim",
  "handoff changes restabilized",
] as const;

/** A commit window funded inside a native step under pressure (writer floors steps 2-3). */
export const NATIVE_COMMIT_FUNDING_REACH = [
  "forecasts retired before the step",
  "commit funded as holder growth",
  "served ahead of an earlier admission",
  "refused above the cap",
  "earlier admission served afterwards",
] as const;

/** Commit encoding linear in the undo log (write/stream-body.ts effects). */
export const COMMIT_EFFECTS_LINEAR_REACH = [
  "streamed commit",
  "root then body inserts",
  "root then body deletes",
  "several thousand undo entries",
] as const;

/** A native step's minimum at the capacity boundary (writer floors). */
export const NATIVE_MINIMUM_BOUNDARY_REACH = [
  "live row allocations",
  "live commit allocations",
  "depleted forecasts",
  "fits exactly",
  "fits below the boundary",
  "refused above the boundary",
] as const;

/** Quiet index eligibility belongs to the same synchronous observation as its root cut. */
export const QUIET_INDEX_CUT_REACH = [
  "persisted empty root",
  "stored rows before build",
  "rows after cut before assembly",
  "empty index settled at original cut",
  "nonquiet build holds cut",
  "older pin unchanged",
  "committed",
  "pending commit",
  "pending rollback",
  "NULL payload",
  "all valid",
  "reopen indexed values",
  "exact inventory and continued writes",
  "zero final charge",
] as const;

export const DIRECTORY_OPENER_SETTLEMENT_REACH = [
  "success before owner work",
  "failure before owner work",
  "success after owner work",
  "failure after owner work",
  "deferred consumer",
  "original error retained",
] as const;

export const WRITE_RECOVERY_CREDIT_REACH = [
  "retired scan excluded from native witness",
  "scan buffer owned through suspension",
  "completed scan returned",
  "small live rows",
  "live rows above working floor",
  "prepared row preserved",
  "no prepared row",
  "idle scan forecast returned",
  "retirement idempotent",
  "competing reader progresses",
  "zero final charge",
] as const;

export const WRITE_GROUP_MINIMUM_REACH = [
  "typed whole-group refusal",
  "no admission queued",
  "refused before any buffer allocation",
  "zero final charge",
] as const;

export const WRITE_GROUP_FITTING_REACH = [
  "actual short-value buffers",
  "no required emit-step growth",
  "serialized tails charged before append",
  "shared buffers dropped before refund",
  "exact stored rows",
  "zero final charge",
] as const;

export const WRITE_GROUP_VALUE_REACH = [
  "out-of-line pointer bounds",
  "inline limit",
  "NULL",
  "empty valid value",
  "same-length rollback invalidates cached bounds",
  "exact native group flush",
  "zero final charge",
] as const;

export const WRITE_GROUP_FORECAST_REACH = [
  "above whole-cap typed refusal",
  "no admission attempted",
  "zero final charge",
] as const;

export const WRITE_GROUP_TYPES_REACH = [
  "all physical buffers within preflight",
  "single row",
  "multiple pages",
] as const;

export const WRITE_STEP_CONCURRENCY_REACH = [
  "only live ownership at growth admission",
  "two owners",
  "three owners",
  "four owners",
  "reader retained",
  "merge retained",
  "bounded progress",
  "all owners complete",
  "zero final charge",
] as const;

/** Idle reclamation keeps actual buffers and prepared native handoffs owned. */
export const WRITE_IDLE_FORECAST_REACH = [
  "funded metadata retained across await",
  "live row metadata and WAL buffers",
  "funded merge retained across await",
  "prepared row retained across reclaim",
  "all other dormant credit returned",
  "merge consumes its prepaid buffers",
  "zero final charge",
] as const;

/** Pending readers must be reconsidered when a protected native step becomes idle. */
export const WRITE_IDLE_NOTIFICATION_REACH = [
  "reader queued during active step",
  "real buffers retained",
  "settlement wakes existing admission",
  "zero final charge",
] as const;

/** Reused credit cannot also remain promised as an old metadata forecast. */
export const WRITE_DONATED_METADATA_REACH = [
  "live metadata survives forecast donation",
  "metadata forecast funded",
  "metadata credit donated to row step",
  "merge retains only still funded metadata",
  "real later metadata step readmitted",
  "zero final charge",
] as const;

export const WRITE_LIVE_GROWTH_REACH = [
  "each step fits alone",
  "steps cannot fit with peers' retained rows",
  "every owner keeps rows",
  "some owners keep rows",
  "live rows spilled before waiting",
  "growth waited",
  "growth funded at once",
  "two owners",
  "three owners",
  "four owners",
  "all owners complete",
  "zero final charge",
] as const;

export const WRITE_OPEN_HOLDINGS_REACH = [
  "one byte over refused at open",
  "exact cap admitted at open",
  "one byte under admitted at open",
  "unservable owner minimum refused",
  "zero final charge",
] as const;

export const WRITE_RELEASABLE_HOLDER_REACH = [
  "waited while the pin was held",
  "proceeded after the pin was released",
  "zero final charge",
] as const;

export const WRITE_OWNER_HOLDINGS_REACH = [
  "scratch-control holdings",
  "storage-floor holdings",
  "one byte under the cap admitted",
  "exactly the cap admitted",
  "one byte over the cap refused",
  "zero final charge",
] as const;

export const WRITE_RETAINED_MERGE_REACH = [
  "required metadata retained",
  "merge alone fills the cap",
  "merge alone fits",
  "exact whole cap",
  "below whole cap",
  "zero final charge",
] as const;

export const WRITE_PRIVATE_MERGE_REACH = [
  "complete step exceeds ordinary capacity",
  "whole cap admitted without loan",
  "all private buffers funded",
  "exact whole cap",
  "below whole cap",
  "zero final charge",
] as const;

/** Optional dictionary credit is prepaid before construction, never required for progress. */
export const WRITE_DICTIONARY_PREFLIGHT_REACH = [
  "required future workspace retained",
  "unused optional prepayment reclaimed",
  "preflight precedes every group buffer",
  "competing live allocation",
  "no required emit growth or minimum increase",
  "bounded plain fallback",
  "plentiful dictionary retained",
  "surplus taken, governor free",
  "optional emit growth observed",
  "dictionary resized while emitting",
  "exact NULL and UTF8 rows",
  "zero final charge",
] as const;

export const WRITE_LOAN_NOTIFICATION_REACH = [
  "row loan",
  "metadata loan",
  "commit loan",
  "merge loan",
  "reader queued during phase",
  "loan and real buffer retained",
  "queued reader progresses",
  "zero final charge",
] as const;

export const WRITE_DELTA_OBSERVER_REACH = [
  "resident descriptors",
  "streamed additions",
  "streamed releases",
  "mutable cursor descriptors copied",
  "cursors closed before prepare returns",
  "snapshot survives source retirement",
] as const;

export const WRITE_FUNDED_HANDOFF_REACH = [
  "merge first",
  "commit first",
  "finite funding work",
  "funded handoffs consumed",
  "compound metadata funded",
  "idle forecasts returned",
  "real metadata buffer retained",
  "zero final charge",
] as const;

export const WRITE_MEMTABLE_OWNERSHIP_ORACLE_REACH = [
  "live",
  "borrowed",
  "both",
  "actual ownership accepted",
  "unfunded ownership rejected despite spare credit",
] as const;

/** Non-waiting warm credit never becomes a hold-and-wait dependency. */
export const WRITE_WARM_CREDIT_REACH = [
  "warm WAL and merge preserved",
  "cold forecasts transferred before wait",
  "no denied growth before internal transfer",
  "real buffers retained",
  "rows",
  "metadata",
  "zero final charge",
] as const;

export const RESIDENT_RANGE_REACH = [
  "bounded resident minimum",
  "real delta replacement keeps captured arrays",
  "publication before open",
  "cancel before open",
  "cancel transferred input before next",
  "cancel pending input keeps charge until settle",
  "descending exact locators",
  "ascending exact locators",
  "pinned optional growth denied",
  "zero cursor credits",
] as const;

/**
 * A write step's hold to its last append (next/write/step-hold.test.ts, R*): a step that
 * waits for its rows, with a request queued behind it.
 */
export const STEP_HOLD_REACH = [
  "an INSERT step",
  "an UPDATE step",
  "a step that waited for its rows",
  "a request queued behind it",
  "the request served after it",
  "a step crossing memtables",
  "a step whose metadata minimum was tight",
  "a step whose rows were idle credit when it began",
  "a request that kept its grant",
  "a step whose relief flushed committed rows",
  "a flush whose metadata outgrew the writer's idle credit beside a step",
  "a step's rollback pin funded from its hold",
  "a request queued before the step",
  "a step's pin funded with no idle metadata",
  "a step's pins beside a snapshot of the old state",
  "a pin moved after the step appended rows",
  "a step beside a flush still running when it began",
  "a request that held for good while the step waited",
] as const;

/**
 * The writer's own growth queued in the governor while credit is freed on its own commit or merge
 * account (next/write/credits-queued-growth.test.ts): that idle credit funds it, or the governor
 * serves it first, exactly one of the two.
 */
export const OWN_CREDIT_WAIT_REACH = [
  "served by the re-check",
  "served by the governor first",
  "freed on the commit account",
  "freed on the merge account",
  "a commit window closed with no free",
  "a merge step ended with no free",
  "own credit short of the growth",
  "own credit and free memory fund it together",
  "a later waiter queued behind it",
  "a funded commit taken up with no free",
  "a funded commit taken up, then re-checked",
  "a merge preparation ended without its step",
  "a merge preparation ended, then re-checked",
  "metadata short beside its funded target",
  "metadata short beside it, re-checked",
  "another growth of its own left while it waited",
  "freed after another growth of its own left, then re-checked",
] as const;

/**
 * A write step rolled back while it waits for its rows, then the next step
 * (next/write/step-hold.test.ts): the rolled-back step's admission resumes after the next one
 * began, and must take nothing from it.
 */
export const STEP_CANCEL_REACH = [
  "a step rolled back while it waited (statement)",
  "a step rolled back while it waited (transaction)",
  "its admission resumed after the next step began",
  "its admission resumed while the next step was in flight",
  "the next step waited for its rows",
  "its admission completed after the next step was admitted",
  "the next step written beside the rolled-back one",
] as const;

/** next/write/mark-table.test.ts: deletion marks in explicitly sized tables. */
export const MARK_TABLE_REACH = [
  "a mark restamped",
  "a resize refused",
  "a quoted batch",
  "a quoted batch after a partial prune",
  "a prune",
  "emptied",
  "a table of 1,024 slots or more",
] as const;

/** next/write/mark-table.test.ts: compact uniform-seq bitmap mode used by GroupDeletes. */
export const MARK_TABLE_COMPACT_REACH = [
  "uniform bitmap stored marks",
  "uniform bitmap grew",
  "uniform bitmap restamped pending in O(1)",
  "uniform bitmap promoted on second seq",
  "uniform bitmap promoted on sparse position",
  "uniform bitmap promotion refused",
  "uniform bitmap pruned in O(1)",
] as const;

/** next/write/ordered-entries.test.ts: leaves in shared slabs. */
export const ORDERED_SLABS_REACH = [
  "leaves in slabs",
  "more than one slab",
  "a split",
  "a slab freed",
  "a freed slab's place reused",
  "a refused slab retried",
  "a refused leaf list retried",
  "a refused directory retried",
] as const;

/** next/write/live-refusal-retry.test.ts: a refused slab must not poison subsequent writes. */
export const LIVE_REFUSAL_RETRY_REACH = [
  "committed",
  "an ordered leaf refused",
  "past the cap",
  "every table written after a refusal",
] as const;

/**
 * Replay step shapes checked against the coarse bound (`write/step-charge.ts` `coarseLiveBound`,
 * `write/step-charge-coarse.test.ts`).
 */
export const REPLAY_COARSE_BOUND_REACH = [
  "coarse priced",
  "coarse not priced",
  "not into live chunks",
  "arena grows",
  "key delta resizes",
  "int64 widening input",
  "null input",
  "several indexes",
  "varlen key",
  "value past 64 KiB",
  "numeric coefficients past 2^53 input",
  "numeric limbs input",
  "numeric special input",
  "numeric special after limbs",
  "interval input",
  "index id past 2^31",
  "key entries added",
  "crosses into a new chunk",
  "first NULL in the old chunk while crossing",
  "first index invalid, a later one valid",
] as const;

/**
 * A replayed step that fills a chunk and opens the next
 * (`next/write/step-charge-coarse.test.ts`).
 */
export const REPLAY_CROSSING_ARENA_REACH = [
  "crosses into a new chunk",
  "old arena resizes",
  "new arena past 64 KiB",
  "both arenas grow",
  "NULL input",
  "INT columns beside the varlen one",
  "a new chunk's INT arrays past 64 KiB beside a resize",
] as const;

/** A replayed step's text columns filled one after another in the live chunk (`write/step-charge-coarse.test.ts`). */
export const REPLAY_LIVE_COLUMNS_REACH = [
  "into the live chunk",
  "crosses into a new chunk",
  "two text arenas resize in the live chunk",
  "two text arenas resize in a chunk the step fills",
  "three or more text arenas resize",
  "the larger arena resizes first",
  "the larger arena resizes last",
  "a resized column without NULLs",
  "a resized column with NULLs (value by value)",
  "a text arena past 1 MiB",
  "INT columns beside resized text",
] as const;

/** A replayed step's keys put after its rows, one index after another (`write/step-charge-coarse.test.ts`). */
export const REPLAY_STEP_KEYS_REACH = [
  "into the live chunks",
  "crosses into a new chunk",
  "opens a new memtable",
  "one index",
  "two indexes",
  "three indexes",
  "two indexes over the text column into the live chunks",
  "two indexes over the text column crossing into a new chunk",
  "two indexes over the text column in a new memtable",
  "an index on the INT column",
  "NULL keys",
  "two indexes over the text column",
  "two key arenas resize",
  "larger key arena first",
  "larger key arena last",
  "a key arena resize past 1 MiB",
  "a text arena resize beside a key arena resize",
  "stored keys repeated in the live memtable",
  "stored keys repeated in a new memtable",
  "a repeated key at a full key arena",
  "a repeated key at a full key arena beside a new key",
  "a composite key NULL in one column only",
  "a NULL tuple past the batch target beside a held key",
] as const;

/** Replay slot reuse checked against a fresh encode (`next/write/key-lookup-reuse.test.ts`). */
export const REPLAY_SLOT_REUSE_REACH = [
  "a step finds held keys",
  "a step priced twice",
  "a held key's repeat before a later held key",
  "a step past the record's rows",
  "a put of fewer rows than were priced",
  "a put skipped, its record left",
  "two indexes over the same columns",
] as const;

/** LIVE_KEY_BATCH_UNADMITTED_GROWTH: a live insert step's key batch, charged by its step
 * (next/write/live-key-batch.test.ts). */
export const LIVE_KEY_BATCH_REACH = [
  "the batch grows past 4 KiB",
  "the batch reaches the batch target",
  "the widest index is not the first",
  "the offsets grow",
  "a foreign key's child keys are the widest",
  "a step opens a new memtable",
] as const;

/** A live key batch's key past the batch target, held alone up to twice its size: a later column
 * grows it again beside the buffer it replaces (next/write/step-charge-key-batch.test.ts). */
export const LIVE_KEY_PAST_TARGET_REACH = [
  "a key passes the batch target",
  "a later column regrows a key past the target",
  "a NULL follows a key past the target",
  "a foreign key's child key passes the target",
  "a key past the target holds no 0x00 byte",
  "a key past the target ends its tuple",
  "a NUMERIC or uuid column shares a key past the target",
] as const;

/** Live deletes, updates, cascades and ON CONFLICT arbiters each admit a step before allocating. */
export const LIVE_KEY_WRITER_STEPS_REACH = [
  "a delete chunk of 2,048 rows",
  "a delete's key batch grows past 4 KiB",
  "tombstones open a memtable",
  "a delete marks rows of a durable group",
  "a delete encodes referenced keys",
  "an update's halves share a step",
  "an update changes an indexed key",
  "arbiter keys past 4 KiB",
  "a cascade delete",
  "a cascade in PostgreSQL's order, a chunk at a time",
  "an update keeps wide index keys",
  "a delete step copies keys into its undo entries",
  "a delete step's mark tables grow",
] as const;

/** An UPDATE prices each unchanged index for one copy of the key and two entries. */
export const LIVE_UPDATE_KEPT_KEYS_REACH = [
  "an index whose keys the update keeps",
  "a kept index beside a changed one",
  "a kept index's delta already holds keys",
  "old keys shared by several rows",
  "only kept indexes, and their deltas grow",
  "a chunk of 2,048 rows",
] as const;

/** `write/parked-cursor-turn.test.ts`. */
export const PARKED_CURSOR_TURN_REACH = [
  "a writer's turn went on",
  "a writer's turn refused",
  "a statement's retry went on",
  "a statement's retry refused",
] as const;

/** What the writer does for a statement that keeps nearly all memory (`statement-own-memory`). */
export const STATEMENT_OWN_MEMORY_REACH = [
  "insert",
  "insert many",
  "wide insert",
  "update",
  "delete",
  "create table",
  "sequence in a write",
  "sequence in a read",
  "commit",
  "beside a running flush",
  "beside a recycle",
  "beside a flush that needs more memory",
  "nothing free",
  "some memory free",
  "kept by the statement",
  "kept by another owner",
  "the writer's idle memory was given away",
  "completes",
  "refused",
  "a recycle gave its frames back",
  "rows staged",
  "refused beside a flush that waits for it",
] as const;

/** The same statements when the writer's figure leaves out what stays. */
export const BLIND_FIGURE_REACH = [
  "refused",
  "completes",
  "beside a running flush",
  "beside a recycle",
  "refused beside a flush that waits for it",
] as const;

/** Per-step backpressure wakeup (`idle.test.ts`). */
export const POST_LOAD_STALL_REACH = [
  "writer woke after one merge step while next merge ran",
] as const;

/** Batched multi-table metadata loading on open (`open-batched-load.test.ts`). */
export const BATCHED_LOAD_REACH = [
  "multi-table open batched space reads",
  "batch ReadDeniedError fell back to single-blob reads",
  "corrupted statistics mid-chunk rolled back metadata charges",
  "batched open refused table schemaVersion mismatch",
] as const;

/** A flush that meets the full disk beside a large commit (`full-storage-race-generated`). */
export const FULL_STORAGE_RACE_REACH = [
  "OPFS",
  "IndexedDB",
  "strict",
  "relaxed",
  "a flush refused between a commit's log parts",
  "a flush refused between a commit's last log part and its answer",
  "a flush refused after a commit's answer",
  "large commit refused",
  "large commit stored",
  "closed before a commit's answer",
  "power loss",
  "room again without reopen",
] as const;

/** Forced-yield write-path slicing and mutant guards (`write-task-slicing`). */
export const WRITE_TASK_SLICING_REACH = [
  "unique violation at exact suspect yield boundary",
  "unique violation past suspect yield boundary",
  "non-uniform backfill delta rejected from staging",
] as const;

/** Stored key forwards against their model (`write/key-moves.test.ts`). */
export const WRITE_KEY_MOVES_STATES = [
  "chain",
  "swap",
  "expired",
  "old key resolved",
  "reference followed",
  "unchecked reference moved",
  "unchecked reference without a row",
  "retired key refused",
  "row of a forward deleted",
  "savepoint rollback",
  "crash",
  "reopen",
  "export and import",
  "changes lost",
  "changes after lost ones",
] as const;
