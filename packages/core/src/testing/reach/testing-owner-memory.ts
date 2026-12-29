/** Declared reach states for owner, client, live, memory, and concurrency campaigns under next/testing. */

/** next/testing/older-reader-memory.test.ts: what readers of several ages read and kept. */
export const OLDER_READER_REACH = [
  "a reader older than a memtable that was flushed",
  "a reader of a memtable that was flushed",
  "two readers of different ages",
  "a newer reader closed first",
  "read by the index after the flush",
  "rows deleted after the reader opened",
  "TRUNCATE behind a reader",
  "a rolled back write behind a reader",
  "indexes merged behind a reader",
  "a crash after a large commit",
  "a reader of a replayed memtable that was flushed",
] as const;

/** next/testing/added-column-migrate.test.ts: what happened to a column SQL added, then migrate(). */
export const ADDED_MIGRATE_REACH = [
  "a table of a schema",
  "literal default",
  "computed default",
  "SET DEFAULT",
  "DROP DEFAULT",
  "RENAME",
  "renamed by the schema",
  "reopened",
  "exported and imported",
  "a migration that changed a default",
  "a schema that names SQL's value",
  "a declared backfill stays",
] as const;

export const DURABLE_LONG_KEY_REACH = [
  "coherent older profile loaded",
  "older own floor accepted",
  "same manifest reader refusal",
  "WAL-only invalidation",
  "replayed invalidation",
  "valid index replayed behind an invalidated one",
  "memory",
  "sim",
  "13107-unit boundary",
  "older OPFS zero writes",
  "older IDB zero writes",
  "first root slot",
  "second root slot",
  "complete native tree",
  "partial native tree",
] as const;

export const DURABLE_REGISTRY_REACH = [
  "groupAggregate",
  "databaseIdentity",
  "ftsJournal",
  "ftsRoot",
  "ftsTerms",
  "ftsPostings",
  "ftsDocuments",
  "ftsDelta",
  "snapshot",
  "snapshotFrame",
  "snapshotFooter",
  "snapshotColumn",
  "snapshotCatalog",
  "snapshotSequence",
  "rootSlot",
  "epochSlot",
  "logHeader",
  "logFrame",
  "manifest",
  "groupRoot",
  "groupPage",
  "deletionBitmap",
  "groupIndex",
  "tableStatistics",
  "extentList",
  "pageDirectory",
  "page",
  "largeValue",
  "sketch",
  "commitBody",
  "column",
  "catalog",
  "catalogChange",
  "catalogRoot",
  "catalogPage",
  "runBlock",
  "runIndex",
  "runFences",
  "runBloomDirectory",
  "runBloom",
  "runKeyPointer",
  "runKeyDescriptor",
  "runKeyDirectory",
  "runKeyPayload",
  "arrayValue",
] as const;

export const DELETION_BITMAP_REACH = [
  "empty",
  "partial word",
  "whole word",
  "multiple words",
  "unaligned input",
  "short",
  "long",
  "nonword length",
  "tail bit",
  "unchanged input",
  "cache hit",
  "async read",
] as const;

export const DURABLE_FIELD_REACH = [
  "request flag",
  "column flag",
  "column boolean",
  "NULL payload",
  "array boolean",
  "catalog operation",
  "run flags",
  "array bitmap",
  "page padding",
] as const;

export const DURABLE_STARTUP_REACH = [
  "minimum reader",
  "minimum writer",
  "manifest format",
  "root-0",
  "root-1",
  "fresh snapshot",
  "stale snapshot",
  "partial tree",
  "complete tree",
  "OPFS unchanged",
  "IDB unchanged",
  "zero writes",
] as const;

export const DURABLE_ALIAS_REACH = ["logical manifest", "lazy root", "dictionary"] as const;

export const DURABLE_NATIVE_REACH = [
  "rootSlot",
  "logHeader",
  "OPFS",
  "IDB",
  "all registered native fields",
  "reserved u53 bits",
] as const;

export const DURABLE_CATALOG_REACH = [
  "physical",
  "index kind",
  "index role",
  "foreign action",
  "scalar number",
  "missing form",
  "missing layout",
] as const;

export const DURABLE_READ_REACH = ["blocked", "progress"] as const;

export const LONG_KEY_LIMIT_STATES = [
  "catalog policy corruption refusal",
  "float32 full equality width",
  "other fixed equality widths",
  "canonical domain term costs",
  "enum without native cache",
  "other domain components",
  "typed semantic refusal",
  "legacy scalar secondary",
  "composite primary budget",
  "secondary tuple budget",
  "scalar primary budget",
  "flat",
  "constant",
  "dictionary",
  "UTF16 astral",
  "embedded NUL",
  "other Unicode",
  "UTF8 width is not units",
  "write refusal atomic",
  "invalid secondary scans",
  "prepared replan",
  "update and delete",
  "durable catalog policy",
  "old ready snapshot",
  "transaction undo",
  "savepoint undo",
  "backfill invalidation",
  "backfill replay",
] as const;

/**
 * next/write/engine.ts `#replayInvalidationsOwed` and the replay checks it rests on: one commit
 * invalidates indexes, maybe retires them, and the log may lack a record or carry a faulty one.
 */
export const OVERSIZED_INVALIDATION_REPLAY_STATES = [
  "backfill invalidates",
  "insert invalidates",
  "short key stays valid",
  "two indexes invalidated in one commit",
  "first index kept beside a second",
  "name reused under a new id",
  "index dropped",
  "table dropped",
  "index kept",
  "unrelated ALTER keeps the invalid flag",
  "WAL reopen",
  "power-loss image",
  "retired invalidated index recovers",
  "kept invalidated index recovers",
  "every invalidation missing refused",
  "only the first invalidation missing refused",
  "ALTER dropping the invalid flag refused",
  "retired index id reused refused",
  "another table's ALTER listing a live id refused",
  "CREATE TABLE listing a live id refused",
  "CREATE TABLE listing a dropped id refused",
  "ALTER adding an index it did not build refused",
  "CREATE TABLE listing one id twice refused",
  "ALTER listing one id twice refused",
  "ALTER leaving out an index refused",
] as const;

/** next/write/engine.ts `#replayCatalog`: a build that a later truncate in its commit replaces. */
export const TRUNCATE_REPLACES_BUILD_STATES = [
  "oversized row deleted before the build",
  "oversized row kept before the build",
  "unique build",
  "index dropped before the truncate",
  "index survives valid",
  "index survives invalid",
  "short row after the truncate",
  "oversized row after the truncate",
  "no row after the truncate",
  "build before the truncate",
  "build after the truncate",
  "another table truncated after the build",
  "another table's build invalidated",
  "another table's unlogged build refused",
  "another table's unlogged build replaced by its truncate",
  "WAL reopen",
  "power-loss image",
] as const;

export const SEMI_ANTI_KEY_GROWTH_REACH = [
  "catalogue semi",
  "catalogue anti",
  "more than 8192 right keys",
  "wide correlation",
  "NULL correlation",
  "PG exact",
  "zero resources",
] as const;

/** A pin-delayed journal backlog changes disk pages, never resident frame capacity. */
export const METADATA_JOURNAL_REACH = [
  "multi page input",
  "cursor protects released owner",
  "constant time chain reuse",
  "disk queue backlog",
  "admitted before frames",
  "close returns charge",
] as const;

/** Pair streams keep the same memory reservation across external sort and list set operations. */
export const METADATA_EXTENTS_REACH = [
  "extended cancellation history",
  "external passes",
  "odd external tail",
  "exact duplicates coalesce",
  "difference",
  "union",
  "wide offsets",
  "fixed admission",
] as const;

/** Every scripted private-journal write failure must preserve its cause and return memory. */
export const METADATA_WRITE_FAULT_REACH = ["native error preserved", "zero final charge"] as const;

/** Native record clipping and list reads stay inside the prepaid response/copy allowance. */
export const STORAGE_BOUNDED_IO_REACH = [
  "one boundary response",
  "bounded copy",
  "serial record read",
  "outside bytes preserved",
  "lazy",
  "eager",
] as const;

/**
 * A statement refused part way through its rows (next/testing/refused-batch.test.ts): by a NUMERIC
 * past 128 bits or a refused memory charge, in the batch's first memory chunk or a later one, in
 * each transaction mode, and reopened with and without a flush.
 */
export const REFUSED_BATCH_REACH = [
  "encode refusal in the batch's first chunk",
  "encode refusal in the batch's later chunk",
  "memory refusal in the batch's first chunk",
  "memory refusal in the batch's later chunk",
  "refused in autocommit",
  "refused in transaction",
  "refused in savepoint",
  "reopened after a flush",
  "reopened without a flush",
] as const;

/**
 * The client's statement classifier against the front end (next/testing/owner-statement-kind
 * .test.ts): every kind the front end compiles, multi-statement text, text it refuses, and text it
 * compiles past a line comment ended by a carriage return, a nested comment hiding a keyword, or a
 * bracketed comment holding `--`.
 */
export const STATEMENT_KIND_STATES = [
  "compiled begin",
  "compiled commit",
  "compiled rollback",
  "compiled savepoint",
  "compiled other",
  "multi-statement",
  "refused by the front end",
  "compiled past a line comment ended by a carriage return",
  "compiled past a nested comment that hides a keyword",
  "compiled past a bracketed comment holding --",
] as const;

/**
 * Pending requests resolved through the ledger after an owner death
 * (next/testing/owner-election.test.ts): a lost reply answered from the ledger, an absence proven,
 * an effect left unknown.
 */
export const LEDGER_RESOLUTION_STATES = [
  "commit replayed",
  "commit none",
  "inc replayed",
  "inc unknown",
] as const;

/**
 * A session's barrier after a reconnect (next/testing/owner-election.test.ts): a fresh request
 * refused while a loss stands, and run after a confirmed end discharged it.
 */
export const BARRIER_RESOLUTION_STATES = [
  "refused while lost",
  "ran after a confirmed end",
  "ran after an explicit ROLLBACK",
  "lost again after a confirmed end",
  "ran, never lost",
] as const;

/**
 * A broker replaced under its ports (next/testing/owner-election.test.ts, WebKit 26.6's
 * SharedWorker restart, next/owner/webkit-sharedworker.md): the restart overlapped a client's
 * broker request; it emptied a live owner's registration; it emptied a client's wait for one; a
 * request id reached one instance twice.
 */
export const BROKER_RESTART_STATES = [
  "restart during connect",
  "restart while the owner is registered",
  "restart with a client waiting",
  "duplicate request delivered",
  "broker died without a word",
] as const;

/** Tabs of builds with their own brokers, engines and protocols (owner-election.test.ts). */
export const OWNER_BUILD_STATES = [
  "a tab of another build",
  "a later build hosts",
  "three builds at once",
  "the owner's tab goes, another build's stays",
  "one engine",
  "rising engines",
  "a new protocol",
  "a new app version",
  "an older protocol is superseded",
  "an older app version is superseded",
] as const;

/** Pages that a newer build leaves behind (owner-superseded-pages.test.ts). */
export const SUPERSEDED_PAGE_STATES = [
  "no common protocol",
  "a later version of the app",
  "a page whose cache keeps the old build",
  "a page that reloads into the newer build",
  "a newer tab that cannot host",
  "a newer tab waits for the older ones",
  "a newer tab that waited works",
  "another old tab takes the database",
  "a broker that never answers",
  "a broker of a later build",
  "no broker",
  "the server is away",
  "a frozen page",
  "one page reloads again",
] as const;

/** Pages that stop without an event (owner-stopped-page.test.ts). */
export const STOPPED_PAGE_STATES = [
  "a connected page stops",
  "a page that hosts stops",
  "a page stops as it is granted the host lock",
  "the host closes beside a stopped page",
  "a stopped page goes on",
  "a page leaves",
  "a page calls as it leaves",
  "a page comes back",
  "a worker that runs ends",
  "a worker ends as it starts",
  "a worker file loads for longer than a stopped page may have the host lock",
  "a page of a newer version leaves while its worker starts",
  "a page of a newer version cannot run the database",
  "a page is of an older version than another",
  "a page without a broker",
] as const;

/** Discovery must finish despite responsive negative replies, failed hellos or stuck startup. */
export const OWNER_DISCOVERY_STATES = [
  "delayed event-loop turn",
  "noOwner",
  "unreachable",
  "handshake timeout",
  "handshake refusal",
  "handshake newer",
  "never ready",
  "slow startup",
  "lock released late",
  "startup fails",
  "ready then dies",
  "silent then dies",
  "lock wait",
  "sent unanswered",
  "never sent",
  "startup throws",
  "broker throws",
] as const;

/** Registration loss is independent of instance announcements and includes lost acknowledgements. */
export const BROKER_REGISTRATION_STATES = [
  "register lost after announcement",
  "ack lost",
  "recovered registration",
  "terminal failure",
  "stop cancels retry",
  "host fence cancels retry",
  "same instance repeated",
] as const;

/** Owner lease release (next/testing/owner-step-down.test.ts): publication waits for release. */
export const OWNER_RELEASE_STATES = [
  "storage session close awaited",
  "active work drains",
  "disconnected work drains",
  "unsettled report",
  "release pending",
  "clean void",
  "clean report",
  "sync unsettled",
  "async unsettled",
  "freeze",
  "pagehide",
  "hidden",
  "superseded",
  "closing",
  "lockLost",
] as const;

export const OUTPUT_BUCKET_POOL_REACH = [
  "held is never reused",
  "release after close",
  "neighbor size reused",
  "slack charged",
  "tight views only",
  "all charges released",
] as const;

/** Independent source-sized shape differential over real cache eviction and group switches. */
export const SHAPE_DIFFERENTIAL_REACH = [
  "separate page and metadata caches",
  "independent source lengths",
  "actual cache eviction",
  "backend reload after eviction",
  "same target switches group",
  "all-valid group",
  "sparse-null group",
  "all-null group",
  "empty range",
  "empty gather",
  "same endpoints different interiors",
] as const;

/** PostgreSQL CTE refcounts count unused referrers, but respect the enclosing query scope. */
export const ROW_LOCK_GRAPH_STATES = [
  "empty view catalog",
  "nonempty view catalog",
  "recursive base",
  "recursive step",
  "recursive both",
  "recursive none",
  "recursive unused",
  "recursive chain",
  "recursive consumed",
  "recursive nested counted",
  "recursive discarded scope",
  "referenced by unused",
  "unreferenced",
  "direct",
  "view",
  "nested view",
  "view graph",
  "materialized",
  "not materialized",
  "chain",
  "multiple references",
  "strongest final clause",
  "point read",
  "scalar view",
  "dead expression",
  "nested scope counted",
  "nested scope discarded",
] as const;

/** Planned locking reads: relation targets, CTE boundaries, expanded views and strongest intent. */
export const ROW_LOCK_INTENT_STATES = [
  "unused stronger CTE",
  "base relation",
  "FROM propagation",
  "constant source",
  "CTE boundary",
  "CTE body",
  "unused CTE",
  "OF target",
  "view clause",
  "nested view",
  "view target",
  "strongest",
] as const;

/**
 * Literal auto-parameterization over integer boundaries (next/testing/autoparameterize.test.ts):
 * a literal lifted into an int4 or int8 slot, a family refused (the original text lowers alone),
 * and a literal the scanner leaves as written (past int8). Reachable before and after integer
 * literals past 2^53 lower as int8.
 */
export const AUTOPARAMETERIZE_LITERAL_STATES = [
  "lifted int4",
  "lifted int8",
  "refused",
  "not lifted",
] as const;

/** Every lock intent survives the parameterized point-read cache. */
export const ROW_LOCK_CACHE_STATES = [
  "none",
  "keyShare",
  "share",
  "noKeyUpdate",
  "update",
] as const;

/** next/testing/open-memory.test.ts: opening a database at caps around the smallest that opens it. */
export const OPEN_MEMORY_REACH = [
  "opened",
  "refused below the owner's minimum",
  "refused for the opening's metadata",
] as const;

/** Point and range lookups sized over only the groups their keys name. */
export const KEY_LOOKUP_SIZING_REACH = [
  "point",
  "missing key",
  "duplicate IN probes",
  "range",
  "range over the bound",
  "parameter",
  "ordered by the key",
  "work bound",
  "fallback",
  "PG exact",
] as const;

/** Exact key families, coefficients, non-finite RANGE and parser-owned offset precision. */
export const LOWER_M3_TYPES_REACH = [
  "int64 RANGE",
  "float4 offset",
  "outer chain",
  "INNER",
  "LEFT",
  "RIGHT",
  "FULL",
  "CROSS",
  "k",
  "t",
  "f",
  "n",
  "x",
  "IN",
  "NOT IN",
  "exact offsets",
  "parameters",
  "non-finite RANGE",
  "wide sum and lag",
  "invalid offsets",
  "released",
] as const;

/** Startup checks differ from RANGE's comparison-time sign check and optimized ranking. */
export const LOWER_M3_OFFSETS_REACH = [
  "reference startup",
  "empty",
  "NULL only",
  "mixed",
  "non-null",
  "ROWS",
  "RANGE",
  "GROUPS",
  "literal",
  "parameter",
  "PRECEDING",
  "FOLLOWING",
  "NULL offset",
  "NaN offset",
  "negative offset",
  "aggregate",
  "navigation",
  "optimized ranking",
  "LIMIT 0",
  "released",
] as const;

/** Cross-width btree in_range overloads, with exact small COUNT outputs against PostgreSQL. */
export const REFERENCE_RANGE_TYPES_REACH = [
  "SMALLINT",
  "INTEGER",
  "REAL",
  "literal",
  "parameter",
  "ASC",
  "DESC",
  "FIRST",
  "LAST",
  "NULL key",
  "rows match",
] as const;

/** Exact NUMERIC literals and float conversion errors across planning and startup boundaries. */
export const RANGE_LITERAL_WIDTH_REACH = [
  "adjacent frames",
  "cloned frames",
  "NUMERIC",
  "NUMERIC(12,2)",
  "DOUBLE PRECISION",
  "empty",
  "NULL only",
  "values",
  "count(*)",
  "row_number()",
  "evaluated",
  "LIMIT 0",
  "typmod distance",
  "tiny or negative",
  "large",
] as const;

/** Production dictionary frames remain exact through stream deltas and real detachment. */
export const RESULT_DICTIONARY_REACH = {
  equality: "dictionary client equality and returned charges",
  codes: "stream dictionary codes and owned deltas",
  fallback: "stream dictionary cap fallback",
  loan: "dictionary delta progress loan repaid before finish",
  predecode: "dictionary wire form chosen before first frame",
  abandoned: "unpublished dictionary reservation returned on cancel",
} as const;

/** Every native owned layout, including floating point payload words, survives transfer exactly. */
export const RESULT_OWNED_LAYOUT_REACH = [
  "bool",
  "i32",
  "f32",
  "f64",
  "i64-safe",
  "i64-wide",
  "fixed16",
  "interval",
  "text",
  "decimal-safe",
  "decimal-i64",
  "decimal-i128",
  "decimal-mixed",
] as const;

/** Explicit output relinquishment and one-use return capabilities. */
export const OUTPUT_RETURN_REACH = [
  "held",
  "released",
  "reused",
  "foreign",
  "not detached",
  "wrong size",
  "replay",
  "detached reuse refused",
  "late",
  "cap",
  "closed",
] as const;

export const OUTPUT_RETURN_PRESSURE_REACH = [
  "stale size replaced",
  "pressure close returns charges",
] as const;

/** A write step waiting for rows, decided without spinning (row-wait-reclaim). */
export const ROW_WAIT_RECLAIM_REACH = [
  "waited for rows",
  "written",
  "refused typed",
  "read a written wide row back through SQL",
  "read back through SQL after a refusal",
  "its metadata minimum waited beside its holdings",
] as const;

/** Reads after an UPDATE that memory refused. */
export const READ_AFTER_REFUSAL_REACH = [
  "refused before its first row",
  "refused after it staged rows",
] as const;

/** Sequence effects are checked when executed; session reads and unexecuted calls stay allowed. */
export const OWNER_SEQUENCE_EFFECT_STATES = [
  "currval",
  "nonexecuted inverse parameter",
  "nextval",
  "nonexecuted filter",
  "nonexecuted case",
  "executed case",
  "nonexecuted parameter",
  "executed parameter",
  "read-only effects",
  "read-write effects",
  "savepoint effects",
  "prepared effects",
  "direct effects",
  "sequence metadata",
] as const;

/** Native extent-list pages are decoded from paid slab views, without per-extent objects. */
export const NATIVE_EXTENT_LIST_REACH = [
  "shared prepaid page windows",
  "shared page descriptor validation",
  "full safe integer offsets",
  "coalesced page reads",
  "synchronous scalar pairs",
] as const;

/** The retirement queue grows on disk and frees bounded batches without publication-time admission. */
export const RETIREMENT_TICKETS_REACH = [
  "pin delayed disk backlog",
  "source owners released",
  "full ordinary capacity",
  "caller loan remains held",
  "next generation guard",
  "two bounded batches per ticket",
] as const;

/** Publication/free progress with a caller that releases ordinary/loan holdings only afterwards. */
export const STORAGE_PRESSURE_REACH = [
  "pinned retirement backlog",
  "no publication admission",
  "caller loan held",
  "abort completes at full cap",
  "audit after reclamation",
] as const;

/** Every native I/O/task suspension of final validation/publication admits additions, never frees. */
export const STORAGE_FINAL_HISTORY_REACH = [
  "tracked hole consumed",
  "monotonic open and extend",
  "publishing writer rejects additions",
  "queued owners retain records",
  "task suspension",
  "metadata suspension",
  "native publish suspension",
  "audit after all orderings",
] as const;

/** next/testing/published-read-signals.test.ts: signal propagation through published reads. */
export const PUBLISHED_READ_SIGNALS_REACH = [
  "reader borrow",
  "reader wait",
  "reader fail",
  "stopped caller listener",
  "cleanup in the caller's listener",
  "memoized read",
  "primitive reason",
] as const;

/**
 * next/testing/stopped-caller-gates.test.ts: a native statement cancelled at each owner gate, with
 * and without an earlier listener that stops the abort event.
 */
export const STOPPED_CALLER_GATES_REACH = [
  "cancelled at native step",
  "cancelled at root funding",
  "cancelled at row bindings",
  "cancelled at registry commands",
  "cancelled at registry following",
  "cancelled at unique check",
  "cancelled at prepaid admission",
  "stopped propagation",
  "cascading statement",
  // Command execution, prefix images, child inputs, pre-commit abort, and pending wait abort.
  "cancelled at command row bindings",
  "cancelled at command unique",
  "cancelled at command references",
  "cancelled at referential execution",
  "cancelled at prefix capture",
  "cancelled at prefix visit",
  "cancelled at child seal",
  "cancelled at child describe",
  "cancelled at child row",
  "cancelled at child retire",
  "informational foreign key",
  "statement signal aborted before commit",
  "abort during a pending wait",
  // Abort while the client captures the statement's parameters.
  "cancelled at parameter capture",
] as const;

export const STORAGE_SERIAL_INDEX_REACH = [
  "bounded native index page",
  "multiple index pages",
  "exact tiny-record image",
] as const;

/** Native open uses immutable list pages directly; their credit survives startup lifetime. */
export const NATIVE_OPEN_REACH = [
  "no payload materialization",
  "startup closed with charged descriptors",
  "caller loan held",
  "audit first",
  "unused close has no payload copy",
  "first publication and reclaim",
  "reopen and audit",
  "full safe-integer coordinates",
  "unordered physical allocations",
  "all credit returned",
] as const;

/** Prevalidated worklists stay within the cap with roots held, avoiding a second root scan. */
export const RETIREMENT_PROOF_REUSE_REACH = [
  "validated difference retained",
  "fallback difference reconstructed",
  "caller drops proof owner",
  "no second root scan",
  "proof waits behind pin",
  "proof waits for next generation",
  "exact proof reclamation",
  "proof abort releases reference",
] as const;

/** Grant-or-spill may change grouping layout, never SQL equality-class multiplicity. */
export const FAST_SIM_DISK_REACH = [
  "seeded file",
  "append",
  "overwrite",
  "write past the end",
  "cut",
  "grown",
  "flush",
  "power loss",
] as const;

/** Bounded private IndexedDB metadata cache, including asynchronous dirty eviction. */
export const IDB_METADATA_CACHE_REACH = [
  "coalesced private writes",
  "exact compact charge",
  "entry and byte cap pressure",
  "credit refused native fallback",
  "close and reopen",
  "cached owner fenced",
  "concurrent sessions and reset",
  "dirty eviction wakes admission",
  "malformed native page refused",
  "failed refused replacement keeps old bytes",
  "failed dirty eviction and reset retry",
  "governor routed through chooser",
  "unsettled native frame retains credit",
  "queued operations fenced before execution",
] as const;

/** Failed private transactions preserve acknowledged bytes and cannot publish clean state. */
export const IDB_METADATA_FAILURE_REACH = [
  "dirty acknowledged page ahead of storage",
  "failed first transaction",
  "old flush committed before failed replacement",
  "consecutive aborts",
  "consecutive callback failures",
  "successful transactions between failed bursts",
  "full to compact replacement",
  "compact to full replacement",
  "both publication oracles after every action",
  "close and reopen agreement",
] as const;

/** Independent checksum and retained-object guards for scratch allocator metadata. */
export const SCRATCH_METADATA_GUARD_REACH = [
  "inspected private ownership across growing extent counts",
  "constant resident inventory matches prepaid workspace",
  "inspected bounded release bookkeeping",
  "inspected buffers released with charge",
  "valid aligned offset redirected into live peer",
  "valid aligned length changed",
  "checksum byte flipped",
  "unused padding byte flipped",
  "corruption refused before release and reuse",
  "corrupted first entry position",
  "corrupted middle entry position",
  "corrupted last entry position",
] as const;

export const SQL_ALIAS_ISOLATION_REACH = [
  "text alias mutation",
  "integer alias mutation",
  "structured transfer",
  "nullable aliases",
  "all resources returned",
] as const;

/** Consumer-level owners, not merely native checkpoint API calls, survive pressure/failure. */
export const RETAINING_LIFECYCLE_REACH = [
  "producer json",
  "producer aggregate",
  "producer mixed",
  "edge checkpoint",
  "edge suspend",
  "edge admission",
  "edge restore",
  "edge close",
  "resume",
  "cancel",
  "fault",
  "queued pressure",
  "snapshot publication",
  "owned parameters",
  "demand",
  "mixed transition",
  "concurrent survivor",
  "one idle account",
  "large binding",
  "small binding",
  "limit 1",
  "limit 2",
  "limit 3",
  "zero files/grants",
  "restore bytes before construction",
  "consumed build excluded",
] as const;

/** Query roots survive sizing handoff without retaining producer grants. */
export const QUERY_ROOT_REUSE_REACH = [
  "sizing and execution share validated root facts",
  "multiple columns and batches",
  "fresh query owns its roots",
  "later query reuses owner validation",
  "cancel after output",
  "zero charges after close",
] as const;

/** Canonical star TEXT classes, shared across source dictionaries with exact NULL equality. */
export const STAR_DICTIONARY_REACH = [
  "flat",
  "dictionary",
  "constant",
  "selection",
  "NULL",
  "dictionary epochs",
  "cross-source equality",
  "owned input",
  "decoded groups",
  "PGlite equality",
  "zero resources",
] as const;

export const STAR_DICTIONARY_FUNDING_REACH = [
  "charged before construction",
  "denied construction",
  "zero charges",
] as const;

export const STAR_BOUND_REACH = [
  "complete resident bounds",
  "missing",
  "not-PK",
  "wide",
  "many",
  "volatile",
  "alias",
] as const;

export const STAR_SQL_REACH = [
  "like",
  "ilike",
  "not-like",
  "escaped-like",
  "one-dimension",
  "two-dimensions",
  "attribute-boolean",
  "left-fallback",
  "stored",
  "single-key",
  "memory",
  "mixed",
  "non-PK",
  "composite",
  "parameter",
  "wide",
  "computed",
  "zero",
  "resident joins",
  "PG exact",
  "generic exact",
  "ascending",
  "descending",
  "aggregate order",
  "lexical top-N",
] as const;

/** One to eight dimension joins, each with the statement forms that can change its answer. */
export const STAR_JOIN_COUNT_REACH = [
  "ordered",
  "ties",
  "row order",
  "filtered",
  "parameter",
  "overflow",
  "division by zero",
  "cast error",
  "small cap",
  "cancel",
  "one to three joins",
  "four to eight joins",
  "error 22003",
  "error 22012",
  "error 22P02",
  "answered under a cap",
  "refused under a cap",
] as const;

export const STAR_PRESSURE_REACH = [
  "release",
  "wait-cancel",
  "read-cancel",
  "read-fault",
  "output-cancel",
  "concurrent",
  "publish",
  "reclaim",
  "atomic wait",
  "holder release",
  "PG exact",
  "protected prepared credit",
  "pinned growth",
  "zero resources",
] as const;

export const NATIVE_COMPOUND_REACH = [
  "word key payload",
  "empty probe",
  "wide collision page",
  "medium collision page",
  "ordinary collision page",
  "ALL",
  "DISTINCT",
  "collision fallback",
  "NULL and duplicate keys",
  "selected dictionary",
  "raw key",
  "encoded key",
  "inner",
  "left",
  "right",
  "full",
  "semi",
  "anti",
  "mark",
  "backpressure",
] as const;

/** Encoded C groups retain a separate key table beside the full-key MARK table. */
export const MARK_GROUP_PROGRESS_REACH = [
  "native",
  "stored",
  "TRUE",
  "FALSE",
  "UNKNOWN",
  "bounded encoder",
  "cleanup",
] as const;

export const COMPOUND_HISTORY_REACH = [
  "afterEach restoration",
  "abandoned shrinker stopped",
  "abandoned observer stopped",
  "queued execution cancelled",
  "late closer inert",
  "idempotent close",
  "zero resources",
] as const;

export const COMPOUND_PROJECTION_REACH = [
  "record",
  "except",
  "hidden large text",
  "hidden integer",
  "selected dictionary",
  "selected flat",
  "wide UTF8 prefix",
  "nonzero slot",
  "loan",
  "PostgreSQL exact",
  "zero resources",
] as const;

/** Read-source admission: actual wide prefixes, not hypothetical maximum-format publications. */
export const SOURCE_WIDE_ADMISSION_REACH = [
  "six or more wide columns",
  "scheduler-normalized allocation peak",
  "few columns",
  "single row",
  "multiple rows",
  "UTF8",
  "ASCII",
  "exact PostgreSQL rows",
  "zero resources",
] as const;

export const SOURCE_READ_RECIPE_REACH = [
  "owner-charged publication retention",
  "competing credit without partial execution holdings",
  "cancelled admission",
  "exact PostgreSQL rows",
  "actual published root recipe",
  "caller-funded complete roots",
  "invisible suffix excluded",
  "producer handoff",
  "zero resources before owner pin release",
  // A preparation that waits releases its recipe (and the recipe's grant) first.
  "waiting attempt holds no lease",
] as const;

export const PROJECTION_PROGRESS_REACH = [
  "wide result delivery",
  "NULL input",
  "NULLIF equal",
  "CASE",
  "nested COALESCE NULLIF",
  "column CASE",
  "short reachable branch",
  "cancelled",
  "PG exact",
  "pinned competitor",
  "ASCII",
  "UTF8",
] as const;

export const HASH_TRANSITION_REACH = [
  "12 keys",
  "16 keys",
  "16 MiB",
  "32 MiB",
  "64 MiB",
  "128 MiB",
  "mixed fixed/byte keys",
  "resident prefix",
  "saved float prefix",
  "ordinary",
  "pinned spill",
  "reclaim release",
  "cancel reclaim",
  "PG exact",
  "distinct parameters",
  "repeated parameters",
  "compound keys",
  "UTF8",
  "zero",
] as const;

export const HASH_RESULT_PROGRESS_REACH = [
  "emitted aliases",
  "small row tail",
  "COUNT only",
  "emitted key",
  "variable aggregate",
  "one-row scan",
  "column",
  "parameter",
  "competitor",
  "12 keys",
  "16 keys",
  "16 MiB",
  "32 MiB",
  "64 MiB",
  "128 MiB",
  "unreachable wide branch",
  "fitting peak",
  "PG exact",
  "zero",
] as const;

export const HASH_SOURCE_VALUE_REACH = [
  "progress floor insufficient",
  "large values",
  "UTF8",
  "repeated rows",
  "multiple columns",
  "charged sizing",
  "zero",
] as const;

/** next/testing/retained-recipe-phase.test.ts */
export const RETAINED_RECIPE_PHASE_REACH = [
  "a restore refused",
  "a restore served",
  "a retained recipe closed at the phase",
  "a 3 MiB parameter",
  "two keys",
] as const;

/** next/testing/retained-key-admission.test.ts */
export const RETAINED_KEY_ADMISSION_REACH = [
  "shape one row",
  "shape chunks",
  "shape stored and resident",
  "shape two memtables",
  // Mixed keys beside many stored groups.
  "shape many groups",
  "form key",
  "form in",
  "form mixed",
  // Keys spread over chunks and groups, aggregate over the retained chunk, and boundary credit.
  "form spread",
  "form aggregate",
  "a wide unselected row beside the key",
  "room below a whole recipe",
  "room between the recipes",
  "beside a writer, rows",
  "beside a writer, refused",
  "beside another holder, rows",
  "beside another holder, waited",
  // Twelve one-segment tables in one UNION, each recipe charged.
  "shape fanout",
  "fanout charged",
  "retention lowered the need",
  "retention needed no more",
  // Staggered copies take turns, each served.
  "staggered 0 ms apart",
  "staggered 1 ms apart",
  "staggered reads took turns",
] as const;

/** next/testing/retained-key-read-generated.test.ts */
export const RETAINED_KEY_READ_REACH = [
  "one chunk retained",
  "several chunks",
  "several sources",
  "stored key",
  "missing key",
  "published during the read",
  "lent while read",
  "wrappers prepaid",
] as const;

/** Answers of queries that spill, over row width, key repeats and cap (spill-differential). */
export const SPILL_DIFFERENTIAL_REACH = [
  "GROUP BY",
  "ordered aggregate",
  "DISTINCT",
  "ORDER BY",
  "join",
  "semi join",
  "window",
  "set operation",
  "spilled",
  "in memory",
  "narrow rows spilled",
  "wide rows spilled",
  "different keys spilled",
  "repeated keys spilled",
  "JSONB keys spilled",
  "array keys spilled",
  "BIGINT keys spilled",
  "TIMESTAMPTZ keys spilled",
  "recent rows",
  "stored rows",
  "refused below its minimum",
] as const;

/** The same answers when memory is refused at any request, over a few very wide rows. */
export const SPILL_REFUSAL_REACH = [
  "GROUP BY",
  "ORDER BY",
  "join",
  "semi join",
  "mark join",
  "set operation",
  "window over small and large partitions",
  "window of wide values",
  "window over wide keys",
  "not refused",
  "completed",
  "ended with 53200",
] as const;

/** next/testing/spill-cost.test.ts: every operator that spills, on stored and on recent rows. */
export const SPILL_COST_REACH = [
  "GROUP BY",
  "DISTINCT",
  "ORDER BY",
  "join",
  "window",
  "wide rows",
  "narrow rows",
  "settled load",
  "right after the load",
  "fits in memory",
] as const;

/** next/testing/expansion-choice.test.ts: both plans of an expanding expression. */
export const EXPANSION_CHOICE_REACH = [
  "computed document",
  "direct plan",
  "spooled plan",
  "small values",
  "out-of-line values",
  "values past the direct limit",
  "NULL operand",
  "parameter operand",
  "concat",
  "JSON text",
  "JSON constructor",
  "numeric text",
  "array text",
  "function of an expansion",
  "SELECT",
  "WHERE",
  "ORDER BY",
  "top-k",
  "GROUP BY",
  "DISTINCT",
  "aggregate argument",
  "HAVING",
  "join key",
  "UNION ALL",
  "scalar subquery",
  "INSERT SELECT",
  "UPDATE",
  "stored groups",
  "memtable",
  "every slice due",
  "NULL read after a suspended one",
  "32 MiB",
  "256 MiB",
] as const;

/** One-row batches that follow full ones (`expansion-choice.test.ts`). */
export const SINGLE_ROW_REACH = [
  "stored groups",
  "memtable",
  "NULL last",
  "document last",
  "missing key last",
] as const;

export const IDENTITY_ALWAYS_REACH = [
  "explicit refused",
  "explicit allowed",
  "insert select",
  "update",
  "upsert",
  "merge",
  "default allowed",
  "batch input",
  "checkpoint",
  "WAL",
  "invalid mode refused",
  "smallint",
  "integer",
  "bigint",
  "plain",
  "quoted",
] as const;

/** Publication keeps original values/indices; extra retained references require a prepaid budget. */
export const MIXED_SOURCE_RECIPE_REACH = [
  "multiple source segments",
  "metadata paid",
  "metadata denied no retain",
  "locators preserved",
  "publication retained",
  "cancelled",
  "exact original rows",
  "all credit returned",
] as const;

/** An update that keeps a unique key skips its probe; PostgreSQL's 23505 outcome stays
 * (next/testing/unique-probe-skip-differential.test.ts). */
export const UNIQUE_PROBE_SKIP_REACH = [
  "key kept, accepted",
  "duplicate, then the key kept",
  "key kept, then the duplicate",
  "assigned key collides",
  "assigned key accepted",
  "rows past a memtable",
  "rows compared",
] as const;

/** Immutable trigger targets and FK edges must enter native rule/admission reach. */
export const STATEMENT_RULE_REACH = [
  "rule minimum includes body targets",
  "raw executor guarded",
  "informational update only",
  "generated key propagation",
  "FK preserves budget",
  "budget diamond",
  "budget zero fires",
  "negative budget writes without firing",
  "unrelated update",
  "insert stops FK edge",
  "delete event differs",
  "RETURNING guarded",
  "plain guarded",
  "guard before mutation",
] as const;

export const COLUMN_RULE_BINDING_REACH = [
  "CHECK refusal",
  "generated refusal",
  "minimum covers binding",
  "complete NOT NULL validator",
  "zero charge",
] as const;

export const SNAPSHOT_RETIRE_CURRENT_REACH = [
  "sharing refused",
  "mixed claims refused",
  "cancel intact",
  "pin survives replacement",
  "exact retired inventory",
] as const;

export const PAGE_CORRUPTION_REACH = [
  "plain",
  "constant",
  "bitmap",
  "for",
  "dictionary",
  "scaled",
  "gzip",
  "encoding",
  "value tag",
  "reserved",
  "unused aux",
  "directory flags",
  "all valid",
  "sparse NULLs",
  "checksum-valid refusal",
  "root and WAL unchanged",
  "reopenable",
  "charges released",
] as const;

export const NATIVE_PROFILE_REACH = [
  "required catalog field",
  "read-optional field",
  "catalog wire type",
  "required feature",
  "assigned vocabulary",
  "unassigned nested vocabulary",
  "unassigned reader",
  "manifest mismatch",
  "assigned selector in preserved population",
] as const;

export const DURABLE_OCTET_REACH = [
  "every unknown octet",
  "page encodings",
  "page value tags",
  "metadata versions",
  "outer selectors",
  "other nested selectors",
] as const;

export const DURABLE_EMBEDDED_OCTET_REACH = [
  "row-id kind",
  "physical type",
  "statistic",
  "physical flags and widths",
  "nested physical tag",
  "directory page encoding",
  "array decimal special",
  "run encoding",
] as const;

export const NATIVE_HLL_REACH = [
  "dense rank",
  "sparse duplicate",
  "sparse order",
  "real stored source",
  "checksums valid",
  "typed first-read refusal",
  "root and WAL unchanged",
  "reopenable",
  "charges released",
] as const;

/** Arbitrary disk-backed release inventories stay bounded under fixed complete credit. */
export const BOUNDED_RETIREMENT_REACH = [
  "large fixed-cap inventory",
  "reverse source",
  "multiple replay windows",
  "previous-root protection",
  "pin protection after both roots drain",
  "exactly-once physical release",
] as const;

/** Every accepted native retirement read, producer and publication keeps its ownership fence. */
export const BOUNDED_RETIREMENT_FENCE_REACH = [
  "packed alias subtraction",
  "exact duplicate union",
  "space-close read fence",
  "release read fence",
  "producer settlement fence",
  "accepted publication fence",
] as const;

/** Refusing admission cannot create a native retirement allocation or consume caller input. */
export const BOUNDED_RETIREMENT_ADMISSION_REACH = [
  "preparation before source",
  "cursor before native read",
  "publication before queue",
] as const;

/** Recovery may use either durable slot, but never the discarded private descriptor file. */
export const BOUNDED_RETIREMENT_CRASH_REACH = [
  "durable exact root",
  "retry then both roots drain",
  "handle every publication step",
  "epoch every publication step",
] as const;

/** Every scalar/fixed-window boundary and reentrant charge may abandon an unfinished capture. */
export const BOUNDED_RETIREMENT_FAULT_REACH = [
  "empty source failure",
  "first item failure",
  "before window failure",
  "at window failure",
  "after window failure",
  "multiple window failure",
  "close at preparation charge",
  "close at owner charge",
  "release at cursor charge",
] as const;

export const RETIREMENT_FAST_FALLBACK_REACH = [
  "throwing refusal",
  "boolean refusal",
  "at threshold",
  "below threshold",
  "disk fits192KiB",
  "exact survivor",
  "no grant growth",
  "foreign error preserved",
  "original root intact",
] as const;

export const ROOT_NATIVE_DUAL_GATE_REACH = [
  "minimum reader",
  "minimum writer",
  "root-0",
  "root-1",
  "partial tree",
  "complete tree",
  "OPFS unchanged",
  "IDB unchanged",
  "concurrent refusals",
  "live lock untouched",
  "zero writes",
] as const;

export const NATIVE_WRITER_PROFILE_REACH = [
  "assigned rewrite vocabulary",
  "unassigned writer",
  "unassigned rewrite vocabulary",
  "read optional field requires writer gate",
  "all record kinds",
  "assigned selector in preserved population",
] as const;

export const ROOT_WRITE_GATE_REACH = [
  "durable reader gate before append",
  "durable writer gate before append",
  "FTS claims after gate",
  "zero charges",
] as const;

export const ROOT_GATE_RACE_REACH = [
  "IDB",
  "OPFS",
  "reader",
  "writer",
  "publication first",
  "probe-steal interval",
  "steal first",
  "refused live owner survives",
  "live owner still writes",
  "stolen queued publication refuses",
] as const;

export const ROOT_GATE_LIVENESS_REACH = [
  "IDB",
  "OPFS",
  "gate granted",
  "future gate granted",
  "before owner steal",
  "after owner steal",
  "immediate notification",
  "delayed notification",
  "publisher completes while opener suspended",
  "same epoch higher generation",
  "stale opener no writes",
  "live owner still writes",
  "compatible takeover preserved",
  "before native fence",
] as const;

export const ROOT_FENCE_BOUNDARY_REACH = [
  "IDB",
  "OPFS",
  "before owner grant",
  "after owner grant",
  "fresh takeover while obsolete opener frozen",
  "durable identity before lease exposure",
  "cancelled waiter never steals later",
  "root and WAL preserved at cut",
] as const;

export const NEXT_CALL_LIST_REACH = ["empty", "ordinary", "large", "exact list"] as const;

export const PROTOTYPE_RUN_LIFETIME_REACH = [
  "already cancelled",
  "cancelled in flight",
  "query error",
  "deferred cleanup",
  "microtask gap",
  "task gap",
  "next observer intact",
] as const;

/** Canonical Result decoding changes representation without changing values or frame ownership. */
export const PUBLIC_RESULT_REACH = [
  "exact int64",
  "three decimal tiers",
  "ISO microseconds",
  "NULL garbage ignored",
  "dictionary deltas",
  "constant expansion",
  "multi-frame concatenation",
  "zero-copy flat view",
] as const;

export const PUBLIC_RESULT_CHANNEL_REACH = [
  "MessageChannel native execution",
  "safe int8 stays bigint",
  "wide int8 stays exact",
  "numeric display scale",
] as const;

export const PUBLIC_TRANSPORT_REACH = [
  "prepared parameter types",
  "structured admin reply",
  "ordinary cursor metadata and completion",
  "views live after close",
  "immutable dictionary prefix",
  "unsent close and cancellation",
  "early return terminal fence",
] as const;

export const PUBLIC_FACADE_REACH = [
  "owner query-only guard",
  "transaction isolation and scope fence",
  "callback rollback",
  "savepoint recovery",
  "private preparation and owned transaction boundary",
  "prepared catalog invalidation",
  "charged bounded prepared cache",
  "uncached prepared fallback",
  "cursor return retains Result and drains pin",
] as const;

export const PUBLIC_FACADE_OUTCOME_REACH = [
  "abort before commit is no effect",
  "commit wins over abort",
  "lost reply ledger replay",
  "lost RETURNING stays committed without result",
  "cursor abort preserves prefix and terminal reason",
] as const;

export const PUBLIC_BOOT_REACH = [
  "native fixed-minimum refusal releases fence",
  "native IDB scratch service",
  "memory backend spill exception",
  "recovery and continued writes",
  "exact native rows",
  "all native charges closed",
] as const;

export const PUBLIC_WORKER_BOOT_REACH = [
  "worker native SQL and exact decode",
  "worker isolated transaction",
  "worker cursor close retains views",
  "worker complete native teardown",
] as const;

export const PUBLIC_CONNECT_REACH = [
  "queued SQL and captured settings",
  "native owner restart and recovery",
  "native owner retained",
  "exact continued native writes",
  "all started owners and locks drained",
] as const;

export const PUBLIC_CONNECT_CLOSE_REACH = ["blocked", "reentrant"] as const;

/** Caller-owned Result projections reuse one decoded payload per dictionary/constant entry. */
export const PUBLIC_RESULT_RETENTION_REACH = [
  "dictionary entry shared",
  "constant entry shared",
  "nested array shared",
  "bytea shared",
  "row before values",
  "tuples before values",
  "views only on explicit request",
] as const;

/** Ordinary delivery relinquishes engine charge without recycling caller-held buffers. */
export const PUBLIC_RESULT_OWNERSHIP_REACH = [
  "delivered frame charge released",
  "actual native return-pool reuse",
  "held Results survive zero owner charge",
  "small cloned delivery",
  "large transferred delivery",
] as const;

export const PUBLIC_SESSION_OUTCOME_REACH = [
  "lost COMMIT replays after retirement",
  "failed rollback reply retires local recovery state",
  "callback body never replayed",
  "default session is not retired",
] as const;

export const PUBLIC_SESSION_FLAGS_REACH = ["default", "missing", "null", "wrongflag"] as const;

/** Internal per-store boot: each selected backend reaches the real owner and drains its lease. */
export const PUBLIC_STORE_ENTRY_REACH = [
  "memory native worker",
  "indexeddb native worker",
  "opfs native worker",
  "exact worker rows",
  "captured lifecycle policy",
  "worker lease and charge cleanup",
] as const;

export const NATIVE_WORKER_BUNDLE_REACH = [
  "variable lag",
  "variable lead",
  "lazy default",
  "signed row offset",
  "minified real entry SQL",
  "native cleanup",
] as const;

export const PUBLIC_RESULT_LABEL_REACH = [
  "direct",
  "derived",
  "cte",
  "union",
  "except",
  "distinct",
  "group",
  "window",
  "join",
  "view",
  "empty",
  "unquoted",
  "aliasList",
  "binding identities",
  "dotted labels",
  "case-sensitive labels",
  "object-property labels",
  "escaped labels",
  "ambiguous name rejects",
  "prepared labels",
  "cursor labels",
] as const;

export const NATIVE_ROW_BORROW_REACH = [
  "BEFORE placeholders",
  "published",
  "resident",
  "frozen leases",
  "generated values",
  "zero ownership",
] as const;

export const NATIVE_INPUT_REACH = [
  "resident",
  "published",
  "index input",
  "scan input",
  "VALUES input",
  "terminal error prefix",
  "successful prefix",
  "parameters retired before apply",
  "no writes",
  "zero ownership",
  "no unused modification spool",
  "multiple probe sort",
  "single probe already ordered",
] as const;

export const NATIVE_BODY_HOST_REACH = [
  "INSERT",
  "UPDATE",
  "DELETE",
  "published",
  "resident",
  "zero rows",
  "rowset",
  "later body prefix",
  "rollback",
  "success",
  "zero ownership",
] as const;

export const NATIVE_BODY_ERROR_REACH = [
  "earlier CHECK",
  "terminal expression",
  "published",
  "resident",
  "zero ownership",
] as const;

export const NATIVE_BODY_PRESSURE_REACH = [
  "published",
  "resident",
  "wide unused payload",
  "small rows",
  "64MiB competing credit",
  "bounded files",
  "zero ownership",
] as const;

/** Query preparation under FIFO contention (next/testing/preparation-credit.test.ts). */
export const PREPARATION_CREDIT_REACH = [
  "restart",
  "restart released a source recipe",
  "credit grew",
  "served from credit",
  "concurrent restarts",
  "cancel during credit wait",
  "publish between attempts",
  "join",
] as const;

export const NATIVE_INPUT_RETENTION_REACH = [
  "empty literal",
  "small literal",
  "large literal",
  "shared aliases",
  "zero ownership",
] as const;

export const NATIVE_BODY_REFERENCE_REACH = [
  "rekey",
  "delete",
  "earlier transaction INSERT",
  "committed child",
  "published",
  "resident",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_ROOT_REACH = [
  "INSERT",
  "UPDATE",
  "DELETE",
  "published",
  "resident",
  "zero matches",
  "rollback",
  "commit",
  "atomic row/BEFORE error",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_ROOT_PRESSURE_REACH = [
  "published",
  "resident",
  "64MiB competing credit",
  "wide unrelated payload",
  "bounded files",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_REACH = [
  "frames1",
  "frames2",
  "frames3",
  "published",
  "resident",
  "zero rows",
  "terminal catalog error",
  "unreachable volatile body excluded",
  "UTF8 order",
  "shipped data/error",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_FK_REACH = [
  "follow",
  "cascade",
  "setNull",
  "setDefault",
  "restrict",
  "noAction",
  "DELETE",
  "UPDATE",
  "body generated parent key",
  "informational follow",
  "non-key update pruned",
  "charged fixed metadata",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_REACH_LIFETIME = [
  "pause retains prepaid metadata",
  "cancel",
  "complete",
  "zero ownership",
] as const;

export const NATIVE_FOLLOW_VISITED_REACH = [
  "wide IDs",
  "low and high coexist",
  "low IDs",
  "dense bits",
  "sparse blocks",
  "command isolation",
  "FK isolation",
  "fixed charged metadata",
  "one shared file",
  "spilled replay",
  "zero ownership",
] as const;

export const FOLLOW_NESTED_AFTER_REACH = [
  "a swap is refused",
  "a rotation is refused",
  "free keys as in PostgreSQL",
  "first position",
  "middle position",
  "last position",
  "published",
  "resident",
  "group23505 before nested22012",
  "immutable nested images FIFO",
  "mid-swap uniqueness waits",
  "nested follow membership overlap",
  "nested explicit RI",
  "nested RI visible to next body",
  "explicit PG action unchanged",
  "zero native charge",
  "body expression reads immediate RI",
] as const;

/** Every kind of work together at a 32 MB cap (next/testing/mixed-load-pressure.test.ts). */
export const MIXED_LOAD_PRESSURE_REACH = [
  "check finished beside the load",
  "reindex finished beside the load",
  "compact finished beside the load",
  "group finished beside the load",
  "cursor finished beside the load",
] as const;

/** Up to twenty statements at once at 22 and 32 MB (next/testing/mixed-crowd-pressure.test.ts). */
export const MIXED_CROWD_REACH = [
  "indexes replaced twice in one transaction",
  "indexes replaced in two transactions",
  "an index of the large table replaced",
  "a large transaction committed",
  "a large transaction rolled back",
  "a cursor held its memory while others waited",
  "a reindex finished",
  "a compaction finished",
  "a statement refused for memory",
] as const;

/** Statements under memory pressure while storage is slow (next/testing/slow-storage-pressure.test.ts). */
export const SLOW_STORAGE_REACH = [
  "a sort finished",
  "a grouping finished",
  "a join finished",
  "a window finished",
  "an update finished",
  "an insert finished",
  "a delete finished",
  "waited out a slow publish",
  "waited out a slow writeData",
] as const;

/** Statements that could wait for each other or themselves (next/testing/wait-cycles.test.ts). */
export const WAIT_CYCLES_REACH = [
  "finished beside nobody",
  "finished beside a reader",
  "finished beside a reader of subqueries",
  "finished beside a parked cursor",
  "a reader finished beside the statement",
  "a reader refused beside the statement",
  "refused with 53200",
] as const;

/** What a query names while it waits (next/testing/statement-names-memory.test.ts). */
export const STATEMENT_NAMES_MEMORY_REACH = [
  "answered while short of memory",
  "a request refused as if others used the memory",
  "a wait beside memory the query keeps",
] as const;

/** Writes beside cursors nobody reads on (next/testing/parked-cursor-memory.test.ts). */
export const PARKED_CURSOR_MEMORY_REACH = [
  "recent rows",
  "stored rows",
  "compacted beside a cursor",
  "read to its end after the writes",
  "closed before its end",
] as const;

/** Probes for faster plans under memory pressure (next/testing/optional-probe.test.ts). */
export const OPTIONAL_PROBE_REACH = [
  "aggregate probe made",
  "percentile probe made",
  "grew past what it asked for",
  "refused more, and gave up",
] as const;

/** Every charge of a publication refused once (next/testing/publication-refusal.test.ts). */
export const PUBLICATION_REFUSAL_REACH = [
  "flush refused and retried",
  "merge refused and retried",
  "recycle refused and retried",
  "idle refused and retried",
  "fts refused and retried",
  "compact refused and retried",
  "stage refused and retried",
] as const;

/** Publications under metadata pressure (next/write/publication-funding.test.ts). */
export const PUBLICATION_PRESSURE_REACH = [
  "refused after switch",
  "small cap only",
  "wide row",
  "flush",
  "recycle",
  "merge",
] as const;

/** Computed INSERT ... SELECT, UPDATE and DELETE against PostgreSQL (dml-computed-differential). */
export const DML_COMPUTED_REACH = [
  "series source",
  "table source",
  "values source",
  "join source",
  "aggregate source",
  "limited subquery source",
  "concatenation",
  "cast",
  "arithmetic",
  "coalesce",
  "nullif",
  "case",
  "null text propagated",
  "concatenation predicate",
  "update concatenation",
  "delete concatenation predicate",
  "large insert",
  "insert returning",
  "update returning",
  "delete returning",
] as const;

/** Set operations against PostgreSQL (set-operation-differential). */
export const SET_OPERATION_REACH = [
  "union all",
  "union",
  "intersect",
  "intersect all",
  "except",
  "except all",
  "mixed chain",
  "two arms",
  "three or more arms",
  "coerced arm",
  "empty arm",
  "renamed arm",
  "duplicates kept",
  "bag",
  "ordered",
  "ordinal",
  "ordinal over a nested first member",
  "aggregated",
  "grouped",
  "joined",
  "insert",
  "rollup",
  "cube",
  "grouping sets",
  "refused like PostgreSQL",
  "phase arm refused under UNION ALL",
  "phase arm in a hash-count set operation",
] as const;

export const FOLLOW_NESTED_PRESSURE_REACH = [
  "prepaid writer progresses with competitor retained",
  "published",
  "resident",
  "64MiB competing credit",
  "wide unchanged payload",
  "bounded active files",
  "deferred FIFO exact",
  "zero native charge",
] as const;

/** Native trigger bodies' input queries: point and range lookups on prepaid shares. */
export const NATIVE_BODY_SIZING_REACH = [
  "published",
  "resident",
  "competitor holds the spare credit",
  "native body admitted",
  "point lookup in nested AFTER",
  "range lookup in nested AFTER",
  "range lookup past the last key",
] as const;

export const FOLLOW_NESTED_BOUNDARY_REACH = [
  "published",
  "resident",
  "a rotation beside a body that writes the children is refused",
  "spent budget preserved",
  "depth after completed group",
  "atomic rollback",
  "zero native charge",
] as const;

export const NATIVE_ROOT_LIST_FUNDING_REACH = [
  "pending funding preserved",
  "standalone keeper stays funded",
  "different identity refused",
  "one root reservation",
  "root survives keeper close",
  "zero final charge",
] as const;

/** Where a query's cancellation meets one of its reads (next/testing/scan-read-retirement). */
export const SCAN_ABORT_POINT_REACH = [
  "open inside",
  "open suspended",
  "together inside",
  "together suspended",
  "load inside",
  "load suspended",
  "part inside",
  "part suspended",
  "recent",
  "stored",
  "caller signal",
  "execution cancel",
  "paced by its caller",
  "ends by itself",
] as const;

/** next/testing/owner-close-generated.test.ts: close and replacement histories. */
export const OWNER_CLOSE_REACH = [
  "a read or commit held",
  "the write path failed while a read or commit was held",
  "an import opened while a read or commit was held",
  "an import on a client that exported",
  "an import opened after an earlier importer's client ended",
  "an importer's client ended while it waited",
  "a second import while an ended importer that exported waited",
  "both importers' clients ended behind a commit whose client ended",
  "an import on a client whose dropped connection still ran a held statement",
  "the owner closed while a read or commit was held",
  "the owner closed during an import",
  "an import admitted",
  "a connection greeted after an import began",
  "a connection accepted before an import began, greeted after it ended, then served",
  "every remaining client served again after an import",
  "a read in a transaction failed with the write path",
  "a result beyond its window failed with the write path",
  "a read that had finished failed with the write path",
  "a statement after an error in its transaction answered 25P02",
  "the owner closed at 0 B",
  "a write answered as taking no effect found absent",
  "a write resent during an import found as its answer states",
  "a resend that acknowledged past its first send answered from the ledger",
  "a committed write resent queued behind its session found as its answer states",
  "a queued retry replayed a witnessed unacknowledged commit",
] as const;

export const LIVE_EFFECT_INTEGRATION_REACH = [
  "RI",
  "trigger body",
  "partial statement",
  "migration",
  "snapshot load",
  "zero charges",
] as const;

export const STORE_NAME_REACH = [
  "empty",
  "high surrogate",
  "low surrogate",
  "too long",
  "UTF-8 bound",
  "valid boundary",
] as const;

export const STORAGE_CANONICAL_REACH = [
  "closed IDB fields",
  "LSN high bits",
  "LSN bit 21",
  "LSN bit 22",
  "LSN bit 23",
  "LSN bit 24",
  "LSN bit 25",
  "LSN bit 26",
  "LSN bit 27",
  "LSN bit 28",
  "LSN bit 29",
  "LSN bit 30",
  "LSN bit 31",

  "padding",
  "padding first",
  "padding last",
  "padding interior",
  "frame byte identity",
  "valid",
  "alignment",
  "aligned overlap",
  "safe aligned end",
  "physical end",
] as const;

export const DATABASE_IDENTITY_NATIVE_REACH = [
  "empty database",
  "empty table",
  "populated",
  "OPFS",
  "IndexedDB",
  "ordinary publication",
  "ordinary reopen",
  "replacement",
  "same archive again",
  "replaced reopen",
] as const;

export const OWNER_DATABASE_IDENTITY_REACH = [
  "OPFS",
  "IndexedDB",
  "lost committed reply",
  "committed receipt delivered",
  "SDK retry refused",
  "sticky old session",
  "stale hello before supersede",
  "new session writes",
] as const;

export const OWNER_DATABASE_IDENTITY_QUEUE_REACH = [
  "queued before replacement",
  "arrived after replacement",
  "no stale replay",
  "no queued write",
] as const;

export const CLOSED_DISK_FIXTURE_REACH = [
  "live handles refused",
  "pending writes",
  "lying queued writes",
  "honest durable bytes",
  "epoch carried",
  "isolated append",
  "isolated overwrite",
  "isolated truncate",
  "same seeded power loss",
  "consumed random stream refused",
] as const;

export const CLOSED_DISK_FINGERPRINT_REACH = [
  "current",
  "durable",
  "pending bytes",
  "queued bytes",
  "pending offset",
  "queued offset",
  "pending truncate",
  "queued truncate",
] as const;

export const LIVE_STORE_BINDING_REACH = [
  "captured options",
  "unchanged result repeats no notice",
  "iterator start reset",
  "iterator gap reset",
  "iterator late reset",
  "refresh reentry ready",
  "refresh reentry error",
  "decode error preserves rows",
  "error recovery",
  "ready",
  "update",
  "reconnect reset",
  "keyed patch",
  "decode retirement",
  "resubscribe drains decoder",
  "zero charge",
] as const;

export const LIVE_STORE_DISPOSAL_REACH = [
  "loading",
  "ready",
  "decode",
  "refusal",
  "zero charge",
  "client teardown",
  "activity teardown",
  "capture teardown",
  "no later listener after close",
] as const;

export const LIVE_STORE_ACCOUNT_REACH = [
  "wide source view refused",
  "shadowed source view refused",
  "wide source metadata refused",
  "cold stores bounded",
  "shared refusal",
  "all credit returned",
] as const;

export const LIVE_STORE_CAPTURE_REACH = [
  "scalar",
  "bytes",
  "date",
  "admitted before clone",
  "shadowed buffer",
  "getter once",
  "captured value",
  "zero charge",
] as const;

export const LIVE_STORE_RESET_REACH = [
  "OPFS",
  "IndexedDB",
  "keyed",
  "unkeyed",
  "outstanding",
  "settled",
  "stream",
  "array",
  "pending decoder aborted",
  "empty old baseline",
  "stable typed terminal error",
  "explicit reopen full snapshot",
  "zero receiving charge after close",
] as const;

export const LIVE_STORE_METADATA_REACH = [
  "column labels",
  "type metadata",
  "small metadata admitted",
  "refused before canonical decode",
  "zero charge",
] as const;

export const LIVE_STORE_DATA_REACH = [
  "data",
  "accessor",
  "map",
  "set",
  "shared",
  "keyed",
  "unkeyed",
  "plain binary data admitted",
  "rejected before clone",
  "zero charge",
] as const;

export const LIVE_STORE_CANONICAL_REACH = [
  "scalar mutation",
  "binary mutation",
  "keyed",
  "unkeyed",
  "canonical preserved",
  "zero charge",
] as const;

export const NATIVE_ROOT_CREDITS_REACH = [
  "control precharged",
  "rule workspace protected from image funding",
  "complete private mode",
  "ordinary reserve mode",
  "root floor included once",
  "invalidated funding retried",
  "loan cannot span funding",
  "source cannot span funding",
  "temporary pressure cancels",
  // Cancelled behind a listener that stops the caller's abort event.
  "stopped source cancels",
  "temporary pressure waits",
  "premature close preserves ownership",
  "zero root ownership",
] as const;

/** Static native preparation bounds cover the real lowerer and rule compiler. */
export const NATIVE_PREPARATION_BOUND_REACH = [
  "insert",
  "long chain after a CR-ended comment",
  "long chain after a nested comment",
  "update",
  "delete",
  "long chain",
  "nested CASE",
  "long IN list",
  "long ASCII literal",
  "long non-ASCII literal",
  "subquery",
  "subquery star",
  "wide table",
  "long defaults",
  "generated columns",
  "checks",
  "several bodies",
  "multi-row VALUES",
  "DEFAULT cells",
  "large repeated default",
  "DEFAULT VALUES",
  "copies simpleCase",
  "copies nestedCase",
  "copies between",
  "copies symmetric",
  "copies rowEq",
  "copies rowLt",
  "copies rowIn",
  "copies variance",
  "copies groupRefs",
  "copies usingJoin",
  "copies rowNotIn",
  "copies notBetween",
  "copies betweenInCase",
  "copies quotedKeywords",
  "copies groupingSet",
  "copies rollup",
  "copies rowNotInLiteral",
  "copies rollupWide",
  "copies cubeWide",
] as const;

/** Learned native preparation needs are reused exactly; concurrent statements grow safely. */
/** Preparation allocation scales no faster than its charge, per grammar shape. */
export const NATIVE_PREPARATION_SCALING_REACH = [
  "chain int +",
  "chain int -",
  "chain int *",
  "chain int /",
  "chain numeric +",
  "chain numeric -",
  "chain numeric *",
  "chain numeric /",
  "chain text ||",
  "chain boolean AND",
  "chain boolean OR",
  "chain comparison =",
  "chain comparison <",
  "chain date +",
  "chain date -",
  "chain timestamp +",
  "chain timestamp -",
  "chain interval +",
  "chain interval -",
  "date difference chain",
  "binary chain",
  "column chain",
  "select column chain",
  "nested parentheses",
  "CASE arms",
  "CASE arms in a condition",
  "IN list",
  "row IN list",
  "row NOT IN list",
  "function nesting",
  "subquery nesting",
  "join chain",
  "USING join chain",
  "grouping sets",
  "DEFAULT rows",
  "correlated select items",
  "range LATERAL conditions",
  "OR join chain",
  "large size",
] as const;

/** Trigger-body point lookups whose sizing work does not grow with the memtable. */
export const MEMORY_SIZING_WORK_REACH = [
  "100-row memtable",
  "1,000-row memtable",
  "20,000-row memtable",
  "summaries read",
  "recovered rows",
] as const;

/** A cold native preparation and a foreign governor client grow while contending. */
export const NATIVE_COMMAND_CONTENTION_REACH = [
  "root and foreign client waited at once holding nothing",
  "copies grew the need",
  "large body",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_REUSE_REACH = [
  "reuse in one attempt",
  "parameter sizing changed on reuse",
  "statement and foreign client growing at once",
  "reuse with memory full after admission",
  "large NUMERIC parameter",
  "large body",
  "exact PG rows",
  "zero ownership",
] as const;

/** Native trigger preparation admits its whole bound before building and never waits holding it. */
export const NATIVE_COMMAND_PREPARATION_REACH = [
  "no competing credit",
  "granted after release",
  "cancelled while waiting",
  "waited holding nothing",
  "admissions checked",
  "released and retried",
  "above-cap refusal at the cap",
  "learned working set in one attempt",
  "exact PG rows",
  "large body",
  "several triggers",
  "wide default rules",
  "zero retained ownership",
] as const;

export const NATIVE_COMMAND_FUNDED_REACH = [
  "pressure cancellation",
  "pressure release",
  "exact root count",
  "update RI",
  "delete RI",
  "nested bodies and ordered trace",
  "empty root",
  "nonempty root",
  "published source",
  "resident source",
  "zero retained ownership",
] as const;

export const NATIVE_PROGRAM_STEP_REACH = [
  "fitting legacy minimum never rises",
  "one immutable plan",
  "many immutable plans",
  "successful producer",
  "terminal error prefix",
  "repeated invocations",
  "compiled state retired at each fence",
  "zero ownership",
] as const;

/** Immutable native validation is reused only within its owner. */
export const DIRECTORY_CACHE_NATIVE_REACH = [
  "same blob",
  "different blob",
  "replaced root",
  "eviction",
  "restore",
  "once",
  "dense sketch",
  "sparse sketch",
  "warm query performs no validation",
  "nullable input",
  "all-valid input",
  "eviction returns cache credit",
  "restore creates a new cache scope",
  "once misses are not retained",
  "once execution without windows",
  "once hits do not promote",
  "close with live directory lease",
  "close returns all credit",
] as const;

/** The separate late-materialization scan borrows its owner's directory cache. */
export const DIRECTORY_CACHE_LATE_REACH = [
  "late shape selected",
  "retaining payload primer",
  "ordered index payload",
  "late sort payload",
  "dense sketch",
  "sparse sketch",
  "warm payload performs no validation",
  "once payload opens",
  "nullable payload",
  "all-valid payload",
  "complete PostgreSQL rows",
  "all credit returned",
] as const;

export const PUBLIC_INSPECTION_REACH = [
  "PG catalog types and names",
  "funded metadata delivery",
  "detached caller metadata",
  "queued reply owns credit",
  "explain never executes",
  "explain hides literal payload",
  "private DDL and rollback",
  "catalog drift during admission",
] as const;

export const INSPECTION_ADMISSION_REACH = [
  "cancel queued admission",
  "retry changed source",
  "retry changed recipe",
  "idempotent relinquish",
  "failed build releases charge",
] as const;

export const INSPECTION_RECEIPT_REACH = [
  "connection end releases reply",
  "cancel posted reply releases credit",
  "paused receipt retains credit",
] as const;

export const INSPECTION_RECONNECT_REACH = [
  "lost private inspection refuses",
  "idle inspection resends",
  "rollback restores inspection",
] as const;

export const INSPECTION_LIVENESS_REACH = [
  "live reply retained",
  "non-live became live",
  "lost liveness swept",
  "zero reply ownership",
] as const;

export const INSPECTION_RETIREMENT_REACH = [
  "funded before retirement",
  "closed before reply arrival",
  "cancelled before reply arrival",
  "no late ownership",
] as const;

export const PARAMETER_RESULT_PROGRESS_REACH = [
  "join",
  "except",
  "ASCII",
  "multibyte",
  "additional scalar columns",
  "three columns",
  "five MiB",
  "occupied credit",
  "frame progress",
  "zero retained",
] as const;

export const UTF8_SITES_REACH = [
  "empty",
  "one byte",
  "two bytes",
  "three bytes",
  "four bytes",
  "valid pair",
  "lone high",
  "lone low",
  "BOM character",
  "longer than chunk",
  "pair across chunk",
  "exact recipe",
  "generous recipe",
  "native prefix",
  "native zero",
  "zero retained",
] as const;

export const UTF8_DURABILITY_REACH = [
  "WAL reopen",
  "catalog names and defaults",
  "JSON ledger",
  "published pages reopen",
  "continued writing",
  "NULL payload",
  "non-NULL payload",
  "chunk-boundary pair and lone surrogates",
  "two bytes",
  "three bytes",
  "four bytes",
  "BOM catalog and payload",
  "zero retained",
] as const;

/** Ordinary SQL planning reaches encoded consumption, including a decoded memory tail. */
export const ENCODED_NATIVE_REACH = [
  "native encoded recipe",
  "counted scan rows preserved",
  "duplicate aggregate column binding",
  "stored and memory transitions",
  "null columns",
  "deleted rows",
  "retained generation pinned before update",
  "updated generation flushed",
  "encoded retained generation after flush",
  "scan retained generation after flush",
  "encoded newer generation",
  "scan newer generation",
  "generations keep distinct answers",
  "complete native cleanup",
] as const;

/** Source-only columns retain ordinary dense/gather validation before raw reductions. */
export const ENCODED_SOURCE_DEMAND_REACH = [
  "int64",
  "decimal",
  "interval",
  "dense unselected scalar stays demanded",
  "entire unselected page stays demanded",
  "sparse unsafe scalar stays undemanded",
  "wide source stays direct",
  "undemanded page stays direct",
  "COUNT star",
  "COUNT other column",
  "pure projection hides source column",
  "close returns all credit",
] as const;

/** Source-only out-of-line reads keep dense/gather error order and bounded fallback. */
export const ENCODED_SOURCE_LARGE_DEMAND_REACH = [
  "dense source value remains demanded",
  "wholly unselected value page remains demanded",
  "sparse value stays undemanded",
  "separate undemanded page stays direct",
  "COUNT star",
  "COUNT other column",
  "pure projection hides source column",
  "close returns all credit",
] as const;

/** Noneligible recipes perform no encoded-capability discovery or batch dispatch. */
export const ENCODED_COST_REACH = [
  "plain",
  "selective",
  "grouped",
  "minmax",
  "expression",
  "distinct",
  "filter",
  "float avg",
  "numeric minmax",
  "limited",
  "residual",
  "partial residual",
  "no capability probes",
  "no aggregate capability discovery",
  "no encoded transitions",
  "nullable source",
  "ordinary memory tail",
  "eligible reduction remains encoded",
  "complete cleanup",
] as const;

export const EXECUTOR_DEMAND_ADMISSION_REACH = [
  "pinned competitor denies optional growth",
  "PGlite exact ordered rows",
  "declared widths",
  "unknown widths",
  "descending physical reorder",
  "ascending physical reorder",
  "LIMIT zero",
  "unbounded LIMIT",
  "bound LIMIT",
  "oversized row",
  "nullable input",
  "minimum versus charged peak",
  "zero final query credit",
] as const;

export const EXECUTOR_DEMAND_PUBLICATION_REACH = [
  "resident source retained before publication",
  "publication after complete admission",
  "old snapshot exact values after publication",
  "8MiB query zero final credit",
] as const;

export const EXECUTOR_LEGACY_DEMAND_REACH = [
  "optional range capability absent",
  "complete query fits8MiB",
  "PGlite exact direct projection",
  "ascending",
  "descending",
  "legacy diagnostic cursor exercised",
  "operator requests within reserved capacity",
  "zero final credits",
] as const;

/** Independent factory allocations across input/output batch and variable width boundaries. */
export const EXECUTOR_DEMAND_BOUNDARIES_REACH = [
  "BYTEA",
  "JSON",
  "JSONB",
  "native",
  "ties",
  "distinct",
  "sql-distinct",
  "2047",
  "2048",
  "2049",
  "4097",
  "8193",
  "DISTINCT returns rows beyond offset",
  "wide payload",
  "variable NUMERIC coefficients",
  "safe coefficient source",
  "int64 coefficient source",
  "int128 coefficient source",
  "LIMIT above batch",
  "OFFSET crosses batch",
  "independent backing credit",
  "pinned pressure",
  "PGlite exact rows",
  "zero final credit",
] as const;

/** Insert steps' charge against their allocation (next/testing/memtable-charge-census.test.ts). */
export const MEMTABLE_CHARGE_CENSUS_REACH = [
  "insert",
  "update",
  "copy",
  "allocating step",
  "batch across a chunk",
  "multi-MiB step",
  "several columns growing",
  "secondary index",
  "integers widened in a live chunk",
  "integers widened in a fresh chunk",
  "no primary key",
] as const;

/** Multi-row writes beside another connection's read (next/testing/multi-row-beside-read.test.ts). */
export const MULTI_ROW_BESIDE_READ_REACH = [
  "beside a held read",
  "waited for the read",
  "written at once",
  "two-row memtables",
] as const;

/**
 * The R* admission order over SQL sessions (next/testing/rstar-sessions-generated.test.ts):
 * what A keeps, its step's entry point, B observed queued, and the outcomes.
 */
export const RSTAR_SESSIONS_REACH = [
  "writable transaction",
  "read-only transaction",
  "step: read",
  "step: write",
  "step: trigger write",
  "step: explain",
  "B observed queued",
  "B waits for finite holder",
  "B waits for A's credit",
  "A served past queued B",
  "B served after A ends",
  // A third waiter, a cancellation, running writer work, and writers beside a holding request
  // (a step keeps the rows it was admitted; the turnstile with a holding request is checked in
  // memory/rstar-ordering.test.ts).
  "C waits beside B",
  "C served",
  "B cancelled",
  "flush running during A's step",
  "writers beside a waiting B",
  "writers served beside a waiting B",
  // A log recycle between writer turns ends its turn as a writer's does.
  "a log recycle between writer turns beside B",
] as const;

/**
 * Leading U+FEFF (BOM) must survive every UTF-8 decode path verbatim, matching PostgreSQL
 * (next/testing/bom-utf8-decode.test.ts).
 */
export const BOM_UTF8_DECODE_REACH = [
  "BOM result decode",
  "ASCII after BOM",
  "multibyte UTF-8 after BOM",
  "multiple leading BOMs",
  "empty after BOM",
  "keyed live query",
  "GROUP BY",
  "SIMILAR TO",
  "ORDER BY collation",
  "json literal cast",
  "ARRAY text and enum",
] as const;

/**
 * The stored value limit (next/testing/large-value-limit.test.ts): each value kind and write form
 * refused one past `MAX_VALUE_BYTES` with 54000, each kind accepted near it, a value of exactly the
 * limit and one just out of line accepted, and the acknowledged rows read back after a reopen.
 */
export const LARGE_VALUE_LIMIT_REACH = [
  "text refused past the limit",
  "bytea refused past the limit",
  "jsonb refused past the limit",
  "array refused past the limit",
  "db.insert refused",
  "sql insert refused",
  "sql update refused",
  "text accepted near the limit",
  "bytea accepted near the limit",
  "jsonb accepted near the limit",
  "array accepted near the limit",
  "accepted at exactly the limit",
  "accepted out of line",
  "reopened and read back",
  "jsonb parameter refused for memory",
] as const;

/** Storage that stops answering, or is slow, under load (`silent-storage-generated`). */
export const SILENT_STORAGE_REACH = [
  "strict",
  "relaxed",
  "opened in the page",
  "opened in the worker",
  "log append before a request",
  "log append as it commits",
  "data write before a request",
  "data write as it commits",
  "publish before a request",
  "publish as it commits",
  "data read before a request",
  "data read as it commits",
  "every operation before a request",
  "every operation as it commits",
  "storage that is only slow",
  "effect none",
  "effect unknown",
  "told a live query",
  "close() reported it",
  "opened again in the same place",
  "opened again elsewhere",
  "recovered under the next owner",
  "the same client again",
  "unknown and stored",
  "unknown and lost",
  "an import in the page that is not stored",
  "an import in the page that may be stored",
  "an import in the worker that is not stored",
  "an import in the worker that may be stored",
  "a page that cannot open again",
  "a tab closed beside the owner",
  "a strict close on silent storage",
  "a strict close waited for slow storage",
  "close() said that rows may be lost",
  "closed while the next owner starts",
  "close() waited until the rows were stored",
] as const;

/** A full disk under random writes, reads, maintenance and reopens (`full-storage-generated`). */
export const FULL_STORAGE_REACH = [
  "OPFS",
  "IndexedDB",
  "strict",
  "relaxed",
  "in-page database",
  "worker client",
  "full during the log write",
  "full during a flush",
  "full during a merge",
  "full during open",
  "reads while full",
  "a cursor while full",
  "a read transaction while full",
  "live rows while full",
  "export while full",
  "integrity check while full",
  "schema read while full",
  "write refused",
  "schema change refused",
  "delete refused",
  "compact refused",
  "closed while full",
  "reopened while full",
  "power loss while full",
  "power loss during a write",
  "killed before a root's flush",
  "killed before the log's flush",
  "killed before a transaction's flush",
  "power loss after a kill, a reopen and a write",
  "power loss after a kill, a reopen and reads",
  "recovered without reopen",
  "failed open recovered",
] as const;

/** Kills, power losses and storage errors at any step, then reopens (`open-safety-generated`). */
export const OPEN_SAFETY_REACH = [
  "OPFS",
  "IndexedDB",
  "strict",
  "relaxed",
  "killed while writing the log",
  "killed before the log's flush",
  "killed before a root's flush",
  "killed in a transaction",
  "killed during an open",
  "killed during two opens in a row",
  "open refused by a storage error",
  "operation failed by a storage error",
  "taken over by another tab",
  "power loss right after a reopen showed its rows",
  "power loss after a reopen and a write",
  "import",
  "compact",
] as const;

/** Requests of two tabs at once while the disk fills and frees (`full-storage-load-generated`). */
export const FULL_STORAGE_LOAD_REACH = [
  "OPFS",
  "IndexedDB",
  "strict",
  "relaxed",
  "read while full",
  "export while full",
  "integrity while full",
  "write refused",
  "export refused as retryable",
  "freed while requests ran",
] as const;

/** Refusals beside an open cursor and what they promise (next/testing/refusal-label-beside-cursor). */
export const REFUSAL_LABEL_REACH = [
  "answered beside the cursor",
  "never fits",
  "retried after a reopen",
  "retried on the first owner",
] as const;

/** Grouped min() and max() over computed text at small caps (next/testing/grouped-wide-text-cap). */
export const GROUPED_WIDE_TEXT_REACH = [
  "answered",
  "never fits",
  "small cap",
  "larger cap",
  "beside other recent rows",
  "stored rows",
] as const;

/** Forced-yield DML differential suite (`forced-yield-dml`). */
export const FORCED_YIELD_DML_REACH = [
  "forced-yield bulk insert with concurrent flush and merge",
  "forced-yield update and delete across flushed groups and memtables",
  "forced-yield upsert with 1-row and multi-row conflict paths",
  "forced-yield mid-statement abort",
  "forced-yield savepoint and transaction rollback",
] as const;

/** Cursors sent again after a reconnect (`cursor-reconnect`). */
export const CURSOR_RECONNECT_REACH = [
  "a cursor sent again",
  "several cursors sent again at once",
  "a statement beside a cursor sent again",
  "a transaction beside a cursor sent again",
  "a cursor lost with frames handed out",
  "a write sent again",
  "a query sent again",
  "a cursor behind a write sent again",
  "closed before its end",
  "reconnected twice",
] as const;

/** next/testing/mutable-keys-live.test.ts: what the pages were told. */
export const MUTABLE_KEYS_LIVE_REACH = [
  "a view by an old key",
  "a keyed row under a new key",
  "a row that goes on as another one",
  "a row merged into another of the result",
  "a row merged into one that then got another key",
  "several keys retired in one commit",
  "swap",
  "shift",
  "merged",
  "transaction committed",
  "transaction rolled back",
  "power loss",
  "told by the next owner",
  "forwarding turned off",
  "more than eight keys retired in one commit",
  "reset with key changes",
] as const;

/** next/testing/mutable-keys-off-pglite.test.ts: what PostgreSQL was asked with forwarding off. */
export const MUTABLE_KEYS_OFF_REACH = [
  "a key handed from row to row",
  "a unique value handed on by an upsert",
  "refused by both",
  "swap",
  "shift",
  "chain",
  "rekey by one",
  "rekey by case",
  "rekey by FROM",
  "transaction committed",
  "transaction rolled back",
  "savepoint undone",
  "power loss",
] as const;

/** next/testing/mutable-keys-generated.test.ts: how a retired key was named, and what became of it. */
export const MUTABLE_KEYS_REACH = [
  "= by a retired key",
  "= turned by a retired key",
  "IN by a retired key",
  "= ANY by a retired key",
  "= OR = by a retired key",
  "IS NOT DISTINCT FROM by a retired key",
  "<> by a retired key",
  "NOT IN by a retired key",
  "<> ALL by a retired key",
  "IS DISTINCT FROM by a retired key",
  "NOT = by a retired key",
  "NOT (= OR =) by a retired key",
  "= IS NOT TRUE by a retired key",
  "= AND <> by a retired key",
  "= AND = by a retired key",
  "tuple = by a retired key",
  "tuple IN by a retired key",
  "pinned OR pinned by a retired key",
  "pinned IS NOT DISTINCT FROM by a retired key",
  "tuple <> by a retired key",
  "tuple NOT IN by a retired key",
  "NOT pinned by a retired key",
  "pinned IS NOT TRUE by a retired key",
  "WHERE by a retired key",
  "derived table by a retired key",
  "CTE by a retired key",
  "view by a retired key",
  "view over a constant by a retired key",
  "join ON by a retired key",
  "self join by a retired key",
  "IN subquery by a retired key",
  "EXISTS by a retired key",
  "HAVING by a retired key",
  "FILTER by a retired key",
  "CASE in WHERE by a retired key",
  "UNION ALL by a retired key",
  "a list of retired and other keys",
  "forward to a live row",
  "forward whose row was deleted",
  "expired key asked for",
  "retired key of a row that swaps or shifts",
  "several keys retired in one commit",
  "reference written by a retired key",
  "skip by a retired key",
  "replace by a retired key",
  "guarded upsert by a retired key",
  "skip by a retired key, on another column",
  "replace by a retired key, on another column",
  "update by a retired key",
  "delete by a retired key",
  "batch update by a retired key",
  "batch refuse",
  "batch skip",
  "batch replace",
  "batch update",
  "batch delete",
  "rekey",
  "swap",
  "cycle",
  "chain",
  "shift",
  "merged",
  "merge repeated",
  "rekey by one",
  "rekey by case",
  "rekey by FROM",
  "rekey by MERGE",
  "rekey by batch",
  "refused 21000",
  "refused 23001",
  "refused 23503",
  "refused 23505",
  "refused 23514",
  "refused P0002",
  "transaction committed",
  "transaction rolled back",
  "savepoint undone",
  "refusal undone in a transaction",
  "time passed",
  "retention changed",
  "forwarding turned off",
  "compacted",
  "close",
  "kill",
  "power loss",
] as const;
