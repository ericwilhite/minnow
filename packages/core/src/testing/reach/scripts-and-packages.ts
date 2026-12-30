/** Declared reach states for scripts, browser, differential, and companion-package campaigns. */

/** Ordered hot-key traversal stays linear relative to the legacy input scan. */
export const HOT_KEY_SORT_WORK_STATES = [
  "exact ordered rows",
  "linear stream work",
  "bounded legacy ratio",
] as const;

/** Differential campaign: each source plus both successful and refused SQL must execute. */
export const DIFFERENTIAL_REACH = [
  "conformance",
  "fast-check",
  "interaction",
  "sqllogictest",
  "api-contract",
  "schema",
  "insertBatch",
  "upsertBatch",
  "deleteBatch",
  "reopen",
  "transaction",
  "returning",
  "success",
  "refusal",
] as const;

/**
 * The storage kill campaign (browser-tests/next-storage.spec.ts) on IndexedDB: kills must land
 * inside each kind of step's storage work — the worker had posted `began` and not `settled`, and
 * an IndexedDB transaction was open (`began` alone only proves the outer window).
 */
export const STORAGE_KILL_REACH = [
  "in-write",
  "in-publish",
  "in-reclaim",
  "in-log-flush",
  "in-truncate",
  "in-spill",
] as const;

/**
 * The same campaign on OPFS, whose storage calls are synchronous: termination stops the worker
 * between JavaScript steps, so a kill lands at a step's edges (before it began, between its calls,
 * or after it returned) or after a sync call began and before its end was posted (the call itself
 * has returned), never halfway through a call. Each phase must be hit at an edge; interruption
 * inside the synchronous operations is the simulated physical crash sweeps' (the storage kit over
 * simulated handles, space-crash.test.ts), which crash at every write step.
 */
export const STORAGE_KILL_EDGE_REACH = [
  "at-write",
  "at-publish",
  "at-reclaim",
  "at-log-flush",
  "at-truncate",
  "at-spill",
] as const;

/**
 * The concurrent kill campaign on IndexedDB: a seeded delay arms a native-request gate; kills land
 * with a platform request open (a transaction created and not ended; the backend runs one at a
 * time per connection), of each kind, and while two or more operations are in their windows.
 */
export const STORAGE_CONCURRENT_KILL_REACH = [
  "request-open",
  "publish-request-open",
  "log-request-open",
  "spill-request-open",
  "data-request-open",
  "request-open-with-two-operations-in-windows",
] as const;

/** Production executor export bridge over real transfers and delayed cumulative credits. */
export const EXECUTOR_EXPORT_REACH = [
  "production executor preparation",
  "multiple source groups",
  "sparse nulls",
  "out of line >64KiB",
  "exact transferred values",
  "task-delayed cumulative credit",
  "source survives transfer",
  "execution charges returned",
] as const;

/** Stratified terminal full export and nonterminal/subset/filter policy checks. */
export const EXECUTOR_POLICY_REACH = {
  full: "terminal one-pass window",
  cached: "selective/consumer cache policy",
} as const;

/** Native-request parks must be real, correctly filtered and after a fully posted prefix. */
export const STORAGE_REQUEST_GATE_REACH = [
  "request-after-body-issue",
  "prefix-fully-posted",
  "queued-write-native-batch",
  "no-credit-for-ended-request",
  "no-credit-for-window",
  "concurrent-kind-and-two-windows",
  "bounded-park-wake-never-resumes-storage",
] as const;

/** Controller-side native gate histories, including empty attempts and port teardown. */
export const STORAGE_PHASE_CONTROLLER_REACH = [
  "short-request-phase-parked",
  "no-request-occurrence-advanced",
  "parked-prefix-drained-before-teardown",
] as const;

/** Larger direct terminal batches keep exact values and the existing owner credit bound. */
export const TERMINAL_BATCH_REACH = [
  "ordinary target unchanged",
  "all valid",
  "sparse NULLs",
  "owned frame above 1MiB",
  "unchanged credit bound",
  "exact received values",
  "small credit cap",
] as const;

export const EXPORT_RETURN_REACH = [
  "explicit frame return",
  "credit before frame return",
  "cancel while retained",
  "late return after cancel",
] as const;

/** Executor benchmark inputs retain charged encoded roots and storage lease cleanup. */
export const BENCH_ROOT_ADMISSION_REACH = [
  "single group",
  "multiple groups",
  "warm charged parse",
  "cold charged parse",
  "parse refusal cleanup",
  "mixed lease",
  "payload refusal cleanup",
  "cancelled read",
] as const;

/** Production API benchmark fixture stays on real SQL/owner transport, across repeated queries. */
export const OWNER_API_BENCH_REACH = [
  "export private miss",
  "ordinary retained metadata",
  "real SQL identity projection",
  "wire totals",
  "first export",
  "same connection export",
  "sparse NULLs",
  "all valid",
] as const;

export const OWNER_API_ENVELOPE_REACH = ["rows envelope", "done envelope"] as const;

/** Page-close expectations include every ack, even when recovery precedes several publishes. */
export const STORAGE_PAGE_BOUNDARY_REACH = [
  "waits for the armed acknowledgement",
  "next intent held",
  "one root since recovery",
  "two roots since recovery",
] as const;

/** Copied source buffers are collectible while chunks and owned views remain live. */
export const WRITE_COLUMN_BORROW_STATES = [
  "bool",
  "i32",
  "f32",
  "f64",
  "int64",
  "decimal",
  "varlen",
  "fixed16",
  "interval",
  "flat",
  "constant",
  "dictionary",
  "copied",
  "full",
  "denied",
  "selected rows",
  "dense rows",
  "nullable source",
  "all valid source",
  "single row",
  "partial chunk",
  "full chunk",
  "failed after copied prefix",
] as const;

/** An open cursor must not root cache-owned arrays or encoded bytes after eviction. */
export const WRITE_RANGE_NAVIGATION_LIFETIME_STATES = [
  "desc",
  "bounded asc",
  "bounded desc",
  "1024 keys",
  "16384 keys",
  "131072 keys",
] as const;

export const LISTED_REOPEN_CATALOG_REACH = [
  "native catalog",
  "single publication",
  "multiple publications",
  "audit",
  "no IO charge",
] as const;

export const SEMANTIC_CLEANUP_REACH = [
  "native drain pending",
  "checkpoint before delete",
  "terminate after deletion",
  "client sync failure",
  "client async failure",
  "database close failure",
  "delete failure",
  "all failures retained",
] as const;

export const SEMANTIC_NATIVE_CLEANUP_REACH = [
  "zero drain turns",
  "multiple drain turns",
  "close acknowledged before drain",
  "checkpoint drained before delete",
  "files deleted",
  "worker terminated after deletion",
] as const;

export const OWNER_CLOCK_REACH = ["clock tick exact", "over target remains over"] as const;

export const NATIVE_FIXTURE_REACH = [
  "one-byte chunks",
  "split chunks",
  "ordinary native open and exact bytes",
  "target-local epoch advances",
  "source unchanged",
  "occupied target refused unchanged",
] as const;

/** Baseline ratios are meaningful only for the recorded SQL and dataset scale. */
export const BROWSER_WORKLOAD_REACH = ["SQL changed", "dataset changed", "scale changed"] as const;

/** Shared hosts observe R6; acceptance needs independently qualified host evidence. */
export const R6_OBSERVATION_REACH = [
  "over-target observation",
  "unqualified acceptance refused",
  "qualified target judging",
  "invariants always enforced",
] as const;

/** A version label, fabricated status or missing browser cannot bypass R6 acceptance. */
export const R6_RELEASE_REACH = [
  "valid record",
  "over target refused",
  "unqualified refused",
  "incomplete browsers refused",
  "per-run overshoot refused",
  "0.x unchanged",
  "1.x gated",
] as const;

/** The companion packages over a real database: exact values in, exact values out. */
export const NATIVE_KYSELY_REACH = [
  "exact int8",
  "nullable text",
  "NUMERIC scale",
  "timestamp microseconds",
  "bounded stream",
  "early cursor close",
  "isolated callback",
  "rollback",
  "savepoint recovery",
  "catalog SQL widths",
  "explicit decoding",
  "live bound",
] as const;

export const NATIVE_EXPORT_REACH = [
  "BIGINT decimal tokens",
  "NUMERIC and temporal text",
  "escaped CSV",
  "NULL and arrays",
  "bytea hex",
  "multiple frames",
  "empty header",
  "duplicate columns",
  "cancel closes cursor",
] as const;

export const NATIVE_KYSELY_LIVE_REACH = [
  "plugin SQL",
  "plugin result",
  "native decoding",
  "keyed update",
  "window",
  "refresh",
  "factory disposal",
] as const;

export const GROUP_AGGREGATE_REBASE_REACH = [
  "data moved",
  "directory moved",
  "source length changed",
  "record moved",
  "identity unchanged",
  "no-op mapping",
  "present summary",
  "absent summary",
  "source unchanged",
  "kept record validates",
  "sum record",
  "count record",
  "zero charges",
] as const;

/** Expired ordinary payload and temporary column mappings cannot outlive encoded readiness. */
export const ENCODED_PROJECT_BORROW_REACH = [
  "single projection",
  "nested projections",
  "after readiness",
  "synchronous readiness",
  "receiver error",
  "successful consumption",
  "expired source collected",
  "binding metadata collected",
] as const;
