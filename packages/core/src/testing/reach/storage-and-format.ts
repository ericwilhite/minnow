/** Declared reach states for next/storage, format, page, spill, and low-level campaigns. */

export const LEGACY_PARTIAL_TREE_REACH = [
  "partial",
  "no marker",
  "ack only",
  "unknown file",
  "unknown directory",
  "native name directory",
] as const;

export const LEGACY_HELD_WRITER_REACH = ["held", "closed", "I1 blocked", "I2", "I8"] as const;

export const LEGACY_DELETE_REACH = [
  "no tab",
  "opfs asked",
  "indexeddb asked",
  "opfs in use",
  "indexeddb in use",
  "opfs refused",
  "indexeddb refused",
] as const;

/** A 0.x store beside a 1.0 creation that ended early. */
export const LEGACY_BESIDE_REACH = ["refused", "opened"] as const;

export const LEGACY_REFUSAL_REACH = {
  opfs: ["O5", "O6", "O7", "O8", "O9", "O10", "O11", "O12", "O13", "sync", "no sync", "pre-marker"],
  idb: ["I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8"],
} as const;

export const KNOWN_ROW_ESTIMATE_STATES = [
  "native bytes identical",
  "bounded hint",
  "long row projection",
] as const;

export const KEY_POINTER_CODEC_STATES = [
  "shipped maximum",
  "other lengths",
  "adjacent directory",
  "directory padding",
  "round trip",
  "invalid references",
  "unknown tag",
  "truncation",
] as const;

export const RUN_KEY_CODEC_STATES = [
  "run encodings",
  "unknown run encoding",
  "inline",
  "overflow",
  "shipped text maximum",
  "multiple chunks",
  "unknown tag",
  "truncation",
  "extent bounds",
  "length prefix count checksum",
  "overlap",
] as const;

export const ENCODING_VERSION_STATES = ["old development", "newer", "previous root"] as const;

/** Fixed run arenas may forget holes, but cannot reuse unknown or live bytes. */
export const BOUNDED_FREE_ARENA_REACH = [
  "overflow",
  "unknown",
  "tracked first fit",
  "coalesce",
  "reopen",
  "closed",
] as const;

/** Private metadata and operator spill have independent lifetimes under the same fence. */
export const METADATA_STORE_REACH = [
  "rewrite",
  "spill sweep isolation",
  "metadata reset isolation",
  "fenced",
  "replacement reset",
] as const;

/** XXH32 specialization must retain reference bytes across length, backing, and range offsets. */
export const XXHASH32_REACH = [
  "byte reads",
  "word reads",
  "word reads at an odd byte offset",
  "a range ending at its buffer's end",
  "short key other than five",
  "five byte key",
  "five byte key with shifted backing and range",
  "reused view short words",
  "reused view long words",
  "reused view odd offset",
  "reused view byte tail",
] as const;

/**
 * The scaled-float codec at the safe-integer bounds (next/page/scaled-float.test.ts): a stored
 * page whose base lies within 2^32 of +(2^53 − 1) or −(2^53 − 1), for each delta width and each
 * exponent band, read from the stored header (base sign, width byte, exponent in aux), never
 * inferred from the generator's inputs. Width 0 is the constant-integer case and needs no bound
 * of its own; every cell listed here is reachable: a page of n / 10^e for n within the width's
 * range of the bound, e in the band.
 */
export const SCALED_FLOAT_BOUNDARY_REACH = (["positive", "negative"] as const).flatMap((sign) =>
  ([1, 2, 4] as const).flatMap((width) =>
    (["exponent 0", "exponents 1-6", "exponents 7-15"] as const).map(
      (band) => `${sign} bound, width ${String(width)}, ${band}` as const,
    ),
  ),
);

/**
 * The concurrent workload under simulated power loss (spill/chaos-crash.test.ts): the crash must
 * land while several storage calls (session and spill calls that have started and not yet returned
 * their result) are issued, data and log calls among them.
 */
export const STORAGE_CONCURRENT_CRASH_REACH = [
  "two-or-more-calls-issued",
  "three-or-more-calls-issued",
  "data-call-with-log-call",
  // A data write issued while two write operations are open (began, not settled): the space's
  // write lock admits one data write at a time, so two issued data writes never coexist.
  "data-write-with-two-writers-open",
  "spill-call-with-another",
] as const;

/**
 * Acquisitions sharing one IndexedDB connection object (storage/idb-chain.test.ts): steals and
 * releases must land while another acquisition has a transaction in flight on it, from both
 * backends over the object.
 */
export const STORAGE_SHARED_CONNECTION_REACH = [
  "steal-while-another-in-flight",
  "release-while-another-in-flight",
  "both-backends-owned",
] as const;

/** Density adaptation at raw buffer capacities on both sides of its 64-row preference. */
export const SMALL_PAGE_CAPACITY_REACH = [
  "capacity below 64",
  "capacity at least 64",
  "second flush",
  "interval",
  "fixed16",
  "decimal128",
] as const;

/** Each small-page writer representation and source form runs this independent campaign. */
export const SMALL_PAGE_REPRESENTATION_REACH = [
  "capacity below 64",
  "capacity at least 64",
  "write completed",
  "ordinary read completed",
  "source equality",
  "second flush",
] as const;

/** Stratified independently for every type/representation and source form. */
export const SMALL_PAGE_NULL_STATES = ["all valid", "sparse nulls"] as const;

/** Worker-local graceful storage-campaign stop boundaries. */
export const STORAGE_STEP_DOWN_STATES = [
  "paused log lane",
  "admitted append",
  "go in transit",
] as const;

export const ROOT_CREDIT_REACH = [
  "five overlapping root frames prepaid",
  "large frame credit and encoded compatibility",
  "refusal keeps owned roots and charge intact",
  "independent descriptor accounting",
  "late snapshot release refunds its owner",
] as const;

/** Each original crash-sweep seed must finish every backend/placement combination. */
export const SPACE_CRASH_SWEEP_REACH = [
  "files/growing",
  "files/relocating",
  "IndexedDB/growing",
  "IndexedDB/relocating",
] as const;

/** Append reuse changes allocation cost, never the simulated disk's physical fault law. */
export const SIM_DISK_APPEND_REACH = [
  "amortized append growth",
  "planned physical crash",
  "overwrite truncate and gap",
  "recovery forks before an old suffix",
  "retained immutable views",
  "honest flush",
  "lying flush",
] as const;

/** Scalar pair loops yield at native page I/O or shared-clock slices, not per scalar. */
export const PAIR_PROGRESS_REACH = [
  "slice-bounded clock checks",
  "merge cancellation",
  "frame view reuse",
  "union",
  "difference",
  "retirements",
  "incoming",
  "unused supplied output",
  "page boundary",
  "exact cleanup",
] as const;

/** The fused publication proof, including exact rejection and a non-timing scan-count guard. */
export const PUBLICATION_MERGE_REACH = [
  "mixed ownership",
  "one root scan",
  "exact rounded retirements",
  "unused sealed output",
  "empty current",
  "empty next",
  "all shared",
  "missing claim",
  "extra claim",
  "wrong claim length",
  "duplicate claim",
  "changed shared length",
  "missing sealed owner",
  "wrong sealed length",
  "writer overlaps shared",
  "incoming overlaps left",
  "incoming overlaps right",
  "exact cleanup",
] as const;

/** Exact non-retaining export leases, distinct from optional gap/pool reservations. */
export const EXACT_READ_REACH = [
  "hit",
  "miss",
  "gap",
  "overlap",
  "duplicate",
  "refused",
  "cancelled",
  "error-cleanup",
  "close-held",
  "ordinary-warm",
] as const;

export const EXACT_PACE_REACH = ["timer", "cancelled", "completed", "released"] as const;

/** Both exact-read implementations run every existing seed/history count. */
export const EXACT_READER_REACH = { storage: "storage reader", memory: "memory reader" } as const;

export const EXTENT_PAIR_CODEC_REACH = [
  "distinct offsets",
  "shared offset",
  "mixed offsets",
  "low-word collisions",
  "wide safe integers",
  "small integers",
  "zero length",
  "promoted set remembers every length",
  "exact duplicate refusal",
  "charge refusal before parse",
  "zero charges after failure",
] as const;

/** Packing interns extent identity within a complete root, never between selected graphs. */
export const ROOT_PACKING_REACH = [
  "one packed extent",
  "row IDs share selected data",
  "row IDs share unselected data",
  "complete before selection",
  "selection before complete",
  "fresh selected extent graphs",
  "canonical bytes and zero charges",
] as const;

export const NATIVE_DIRECTORY_BUDGET_REACH = [
  "parsed cache hit",
  "independent native peak",
  "wide float payload",
  "sparse NULLs",
  "all valid",
  "fixed native peak funds page loads",
  "zero charges after cleanup",
] as const;

export const SNAPSHOT_CODEC_REACH = [
  "empty tables",
  "table rows",
  "zero columns",
  "multiple columns",
  "split input",
  "large part",
  "truncation",
  "corruption",
  "reorder",
  "quota",
  "cancel",
  "trailing",
  "all kinds",
] as const;

export const SNAPSHOT_INPUT_REACH = [
  "short id",
  "long id",
  "invalid lsn",
  "no writes",
  "zero charges",
  "legacy refusal",
  "version refusal",
  "sync close failure",
  "async close failure",
] as const;

export const CATALOG_PAGE_REACH = [
  "single page",
  "multiple pages",
  "leaf index",
  "internal index",
  "exact page bytes",
  "exact references",
  "truncation refused",
  "future version refused",
  "flags refused",
  "zero charged resources",
] as const;

export const CATALOG_TREE_REACH = [
  "exact fragments",
  "parent summary refused",
  "page offset refused",
  "early return cleanup",
  "cancellation cleanup",
  "zero resources",
] as const;

export const FTS_DEFINITION_REACH = [
  "exact definition",
  "large IDs",
  "tokenizerVersion",
  "rendererVersion",
  "scorerVersion",
  "config version",
  "invalid IDs",
  "physical state excluded",
  "fixed config",
] as const;

export const FTS_CODEC_REACH = [
  "ftsRoot",
  "ftsTerms",
  "ftsPostings",
  "ftsDocuments",
  "ftsDelta",
  "leaf",
  "branch",
  "wide IDs",
  "raw UTF16",
  "charged ownership",
  "drained",
] as const;

export const ARRAY_VISITOR_REACH = [
  "empty",
  "nonempty",
  "NULL",
  "beforeBytes hook",
  "borrowed bytes",
  "owned decoder bytes",
  "exact shapes",
] as const;

/** next/spill/scratch-pages.test.ts: allocator pages kept in memory, with a full disk. */
export const SCRATCH_PAGES_REACH = [
  "page read from memory",
  "page read back after eviction",
  "eviction refused by quota",
  "append refused by quota",
  "service usable after a refusal",
  "no metadata written",
] as const;

export const CANONICAL_WRITER_REACH = [
  "stored all-NULL constant",
  "stored validity bitmap",
  "stored safe integer lane",
  "stored zero-width delta",
  "stored mixed scales and specials",
  "stored uniform scale",
  "stored out-of-line pointers",
  "stored bool bitmap",
  "stored plain i32",
  "stored plain f32",
  "stored plain f64",
  "stored plain decimal128",
  "stored plain fixed16",
  "stored safe interval",
  "stored wide interval",
  "stored varlen offsets16",
  "stored varlen offsets32",
  "stored FOR i32",
  "stored wide FOR i64",
  "stored safe FOR i64",
  "stored wide FOR decimal64",
  "stored constant i32",
  "stored constant varlen",
  "stored constant dictionary code",
  "stored varlen dictionary codes",
  "stored fixed16 dictionary codes",
  "stored scaled float without patches",
  "stored scaled float with raw patch",
  "stored gzip page",
  "stored dictionary fixed16 payload",
  "stored dictionary offsets32 payload",
] as const;

export const CANONICAL_REFUSAL_REACH = [
  "allocation-free HLL validation",
  "NULL scalar payload",
  "unused aux",
  "all-NULL aux",
  "nondecimal specials",
  "duplicate sparse",
  "unordered sparse",
  "dense ranks",
  "dense at sparse density",
  "sparse at dense density",
  "writer HLL bytes",
] as const;

export const ROOT_DUAL_GATE_REACH = [
  "short capability header corrupt",
  "u32 reader and writer",
  "high sequence independent",
  "borrowed manifest only",
] as const;

export const OWNER_IDENTITY_REACH = [
  "single-word epoch",
  "multi-word epoch",
  "both checksums and zero reserved",
  "all identity fields affect authority",
  "same epoch recovery",
  "takeover advances epoch",
  "hint ties use higher epoch",
] as const;

export const WRITER_INVENTORY_REACH = [
  "fixed record window",
  "bounded hidden record arrays",
  "discard and exact reuse",
  "exact full and ordinal snapshots",
  "all ownership credit returned",
] as const;

export const WRITER_INVENTORY_STORAGE_REACH = ["resident ownership", "spilled ownership"] as const;

export const WRITER_INCREMENTAL_REACH = [
  "linear capture IO",
  "partial chunk and new chunks",
  "bounded resident ownership",
  "older cut falls back exactly",
  "full snapshot remains exact",
  "all ownership returned",
] as const;

export const WRITER_FLUSH_CANCEL_REACH = [
  "compact pages only",
  "cancel after scratch writes",
  "resident ownership survives cancel",
  "retry exact ownership",
  "all cancellation credit returned",
] as const;

export const WRITER_SMALL_CURSOR_REACH = [
  "count bounded window",
  "maximum window",
  "empty no read",
  "all cursor credit returned",
] as const;

export const WRITER_RESIDENT_BACKING_REACH = [
  "small view with oversized backing refused",
  "no owner credit leak",
] as const;

export const WRITER_MIXED_CUT_REACH = [
  "many resident-only increasing cuts",
  "next crossing cut has bounded old overlap",
  "exact crossing suffix",
  "all mixed-cut credit returned",
] as const;

export const CALLBACK_LEDGER_RETIRE_REACH = [
  "single final marker",
  "concurrent final markers",
  "transaction retry refused before ACK",
  "COMMIT replay retained before ACK",
  "ACK frees callback tombstones",
  "old requests stale after ACK",
] as const;

export const MEMORY_SPILL_OFFSET_REACH = [
  "between pages",
  "empty",
  "many pages",
  "few pages",
  "absent",
  "present",
  "exact offset",
] as const;

export const MEMORY_SPILL_NATIVE_OFFSET_REACH = [
  "checksum",
  "payload",
  "many pages",
  "few pages",
  "zero ownership",
] as const;

export const IDB_ENTRY_ALLOCATION_REACH = [
  "parallel read",
  "serial read",
  "one record",
  "multiple records",
  "serial page boundary",
  "no key arrays",
  "extra field refused on read",
] as const;

export const DATABASE_IDENTITY_REACH = [
  "small",
  "wide",
  "successor",
  "exhaustion",
  "zero refused",
  "truncation refused",
  "funded native seed",
  "denied seed",
] as const;

/** Charged metadata-only directory leases and exact immutable cache identities. */
export const DIRECTORY_CACHE_REACH = [
  "same blob",
  "extent length",
  "containing extent",
  "invalid extent",
  "reused address",
  "invalid body",
  "short chunk hit",
  "wrong type hit",
  "eviction",
  "once miss",
  "once hit",
  "cache refusal",
  "close while pinned",
  "late read after close",
  "new owner",
  "pending cold close",
  "overlapping cold opens",
  "pending read owns funded bytes",
  "overlapping reads own funded bytes",
  "shared directory after overlap",
  "forward completion",
  "reverse completion",
  "close between completions",
  "open through both completions",
  "remaining reader keeps pin",
  "overlap cache eviction returns bytes",
  "dense sketch",
  "sparse sketch",
  "invalid body refused on first read",
  "late unpin does not retain",
  "full containing identity checked",
  "hit context rechecked",
  "checksum identity checked",
  "eviction revalidates",
  "once keeps eviction order",
  "owner scope isolated",
  "all credit returned",
] as const;

/** A cached metadata pin must be returned even when the holder's allocator throws. */
export const DIRECTORY_CACHE_HIT_BUDGET_REACH = [
  "throwing holder budget",
  "refused holder budget",
  "once pin returned",
  "ordinary pin returned",
  "failed hit remains evictable",
  "holder credit unchanged",
  "all fixture credit returned",
] as const;

/** Copied directory payload is admitted before parse and remains charged while retained. */
export const DIRECTORY_CACHE_PAYLOAD_REACH = [
  "dense sketch",
  "sparse sketch",
  "byte statistics",
  "integer statistics",
  "retained payload funded",
  "valid payload refused before parse",
  "invalid payload refused before parse",
  "all fixture credit returned",
] as const;

/** A1 bounded group-summary codec: actual header representations and binding refusals. */
export const GROUP_AGGREGATE_CODEC_REACH = [
  "large source identity",
  "int16",
  "int32",
  "int64",
  "decimal",
  "count only",
  "sum",
  "negative coefficient",
  "zero coefficient",
  "positive coefficient",
  "specials",
  "all null",
  "source identity",
  "header refusal",
  "payload refusal",
  "bounded omission",
  "funded decode",
  "released",
] as const;

export const GROUP_AGGREGATE_WRITER_REACH = [
  "int16",
  "int32",
  "int64",
  "decimal",
  "nullable",
  "all valid",
  "mixed scale",
  "fixed scale",
  "specials",
  "multiple pages",
  "packed summaries",
  "metadata only",
  "source bytes",
  "checksum refusal",
  "typed header refusal",
  "bitmap fallback",
  "cancel release",
  "zero charges",
] as const;

export const GROUP_AGGREGATE_FOLD_REACH = [
  "int32 lanes",
  "int64 lanes",
  "int128 lanes",
  "mixed scales",
  "NULL payload",
  "special counts",
  "bounded omission",
  "workspace refusal",
  "exact lane carry",
  "whole group bound",
  "released",
] as const;

export const GROUP_AGGREGATE_PRIORITY_REACH = [
  "summary initially funded",
  "dictionary denied",
  "summary reclaimed",
  "dictionary kept",
  "value bytes identical",
  "zero charges",
] as const;

export const GROUP_AGGREGATE_TASK_REACH = [
  "timer before append",
  "complete paced fold",
  "cancelled paced fold",
  "abort before output",
  "no partial metadata",
  "zero charges",
] as const;

/** Summary bytes stay owned until started I/O has drained. */
export const GROUP_AGGREGATE_TAIL_REACH = [
  "int32",
  "decimal",
  "summary append stalled",
  "signal cancellation",
  "explicit abort",
  "abort waits for started I/O",
  "charge held through I/O",
  "no partial group",
  "unpublished extents released",
  "zero charges",
] as const;

export const GROUP_AGGREGATE_PACK_CANCEL_REACH = [
  "multiple-pack demand",
  "blocked first seal",
  "cancel during next open",
  "no new opens",
  "signal cancellation",
  "explicit abort",
  "no new appends",
  "no partial group",
  "zero charges",
] as const;

/** Encoded selection avoids unused decode scratch; real fallbacks still fund and release it. */
export const PAGE_SELECTION_WORKSPACE_REACH = [
  "int32",
  "int64 FOR",
  "decimal FOR",
  "int64 plain",
  "decimal128 plain",
  "multiple pages",
  "range",
  "refine",
  "mask",
  "nullable",
  "null predicate",
  "encoded without workspace",
  "fallback refused before allocation",
  "fallback charged",
  "workspace reused",
  "closed and released",
] as const;

/** Metadata-only and synchronous payload ownership at the S1 reader seam. */
export const ENCODED_PAGE_BORROW_REACH = [
  "metadata before payload",
  "empty span without payload",
  "unloaded page refused before callback",
  "span endpoints checked",
  "loaded page borrowed without new capacity",
  "closed reader refused",
  "close returns credit",
  "loaded eligibility without transition",
] as const;

export const READ_DEMAND_COVERAGE_REACH = [
  "physical prefix is not complete chunk",
  "whole chunk covers every subinterval",
  "unused byte target not retained",
  "one-row hints cover whole source",
  "zero sizing credits",
] as const;

/**
 * Source sizing over stored pages (next/page/sizing-reads.test.ts): each page shape sizing treats
 * apart, sized for a window and for one value, with its reads grouped and one by one.
 */
export const SIZING_READS_REACH = [
  "gzip page",
  "dictionary chunk with later plain pages",
  "longest value on a plain page of a dictionary chunk",
  "out-of-line values",
  "out-of-line values of a page across windows",
  "null page",
  "plain chunk sized without a page read",
  "grouped reads",
  "row prefix",
  "one-row recipe",
] as const;

/** IndexedDB scratch writeback cache batching, read-ahead, and I/O floor states (`idb-scratch-cache.test.ts`). */
export const IDB_SCRATCH_CACHE_REACH = [
  "clean eviction returned synchronously",
  "dirty batch flushed multiple entries",
  "small read-ahead hit backward read",
  "large forward read-ahead hit sequential read",
  "left-overlap read filled from cache plus read-ahead",
  "ioBudget batched dirty writes with zero cache room",
  "dirty entries flushed to make room for read-ahead",
  "read-ahead clamped above lower dirty entry",
  "read across idbEnd after read-ahead flushed dirty tail",
] as const;

/** next/storage/idb-bytes.test.ts: what a batch of clears met in the stored records. */
export const IDB_LAZY_CLEAR_REACH = [
  "a record reaches into a cleared range where none starts",
  "a record reaches past a cleared range",
  "a cleared range holds nothing",
  "the stored end moves back",
] as const;

/** next/storage/indexeddb.test.ts: how a data write met those queued before it. */
export const IDB_WRITE_ORDER_REACH = [
  "ends inside a write that starts later",
  "starts inside a write that starts earlier",
  "covers a whole write",
  "queued behind a running transaction",
] as const;

/** next/storage/indexeddb-refused.test.ts: what waited behind the failed transaction. */
export const IDB_FAILED_QUEUE_REACH = [
  "log bytes behind it",
  "data behind it",
  "a full batch behind it",
  "refused space",
  "another failure",
] as const;

/** next/storage/space.test.ts: the write that failed while a writer sealed its builders. */
export const FAILED_SEAL_REACH = [
  "the last partial sector",
  "whole sectors",
  "a relocation",
  "after an empty builder",
] as const;
