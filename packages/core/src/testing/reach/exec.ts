/** Declared reach states for next/exec campaigns. */

/** next/exec/kernels/retyped-dictionaries.test.ts: what happened to a dictionary between casts. */
export const RETYPED_REACH = [
  "entries added in place",
  "entries added in a new object",
  "entries replaced",
  "an object used again for other entries",
  "a cast that changes nothing",
  "the same dictionary again",
] as const;

/** next/exec/spill-pool.test.ts: what a step's loan met. */
export const SPILL_POOL_REACH = [
  "loan",
  "loan beside granted room",
  "granted room in use past its step",
  "another holder took bytes during a loan",
  "row's loan held while buffers were freed",
  "row's loan held beside a buffer of the grant's",
  "row asked again for more",
  "row refused for asking the same again",
  "a partition's rows on the grant",
  "a partition's rows on the pool",
  "a partition's rows refused beside a step",
] as const;

/** next/exec/agg/growth.test.ts: the batches whose growth bound was checked. */
export const AGG_GROWTH_REACH = [
  "flat text",
  "flat uuid",
  "flat wide NUMERIC",
  "dictionary text",
  "dictionary uuid",
  "dictionary wide NUMERIC",
  "constant text",
  "constant uuid",
  "constant wide NUMERIC",
  "selected rows",
  "tight growth",
  "one group copied many values",
] as const;

/** Batches of a SUM or AVG of NUMERIC against the bytes that it said they may add. */
export const DECIMAL_SUM_GROWTH_REACH = [
  "declared precision",
  "no precision",
  "flat",
  "dictionary",
  "constant",
  "selected rows",
  "special values",
  "many groups of small values",
  "a first sum past 128 bits",
  "a sum past 128 bits that grows",
  "a sum past 128 bits at a larger scale",
  "a sum that a larger scale alone takes past 128 bits",
  "thousands of digits",
  "saved and restored",
] as const;

/** next/exec/agg/state-transitions.test.ts: float8_accum's state, one update at a time. */
export const AGG_TRANSITION_REACH = [
  "flat",
  "dictionary",
  "constant",
  "NULL",
  "selection",
  "groups grow",
  "ordinary values",
  "special values",
  "near 2^400 values",
  "overflow values",
  "Sxx overflow",
] as const;

/** next/exec/agg/state-transitions.test.ts: where a state's allocation was refused. */
export const AGG_REFUSAL_REACH = [
  "refused first",
  "refused with buffers held",
  "complete",
] as const;

/** next/exec/agg/hash-bound.test.ts: the shapes whose certified workspace was checked. */
export const AGG_HASH_BOUND_REACH = [
  "flat keys",
  "dictionary keys",
  "composite key",
  "NULL key",
  "most groups",
  "groups arrive over batches",
  "text MIN/MAX",
  "exact sums",
] as const;

/** next/exec/agg/frozen-groups.test.ts: keys looked up in a frozen pass's groups. */
export const FROZEN_GROUPS_REACH = [
  "growth funded",
  "resident",
  "new group",
  "selection",
  "dictionary",
  "all key families",
  "64-bit keys small",
  "64-bit keys negative",
  "64-bit keys low word past 2^31",
  "64-bit keys epoch milliseconds",
  "64-bit keys past 2^53",
  "64-bit keys below -2^53",
  "64-bit keys found in the other representation",
  "released",
] as const;

/** next/exec/sort-run-steps.test.ts: how a sort with little room wrote its runs. */
export const SORT_RUN_STEP_REACH = [
  "page written inside a step",
  "page of several rows inside a step",
  "page written on a loan",
  "very wide rows among the others",
  "several runs merged",
] as const;

export const B9_DECIMAL_SUFFIX_REACH = [
  "flat",
  "dictionary",
  "constant",
  "PG first rows",
  "bitmap",
  "sparse pages",
  "generic first",
  "members",
  "restored",
  "NULL",
  "leading zero fallback",
  "large suffix fallback",
  "other prefix fallback",
  "dictionary identity",
  "selection",
  "owned prefix",
  "funded growth",
  "empty prefix",
  "UTF8 prefix",
  "released",
] as const;

export const B9_DECIMAL_SUFFIX_PRESSURE_REACH = [
  "checkpoint",
  "no holdings between phases",
  "PG count",
  "membership before suffix",
  "local dictionaries",
  "selection",
  "16 MiB",
  "released",
] as const;

/** Scalar exact DISTINCT funds the actual slot-load boundary before allocating. */
export const B9_SCALAR_DISTINCT_GROWTH_REACH = [
  "first slot growth",
  "later slot growth",
  "flat",
  "dictionary",
  "NULL",
  "selection",
  "PostgreSQL count",
  "bounded charge",
  "released",
] as const;

export const EXECUTION_RETIREMENT_REACH = [
  "task-yield cancellation",
  "IO cancellation",
  "launch then program",
  "immediate program",
  "queued admission aborted",
  "cancel",
  "dispose",
  "delivery remains prompt",
  "IO abort prompt",
  "sizing drained before retirement",
  "zero charges",
] as const;

/** A 64-bit key table's half-full resize is funded before assignment. */
export const INT64_GROWTH_REACH = [
  "funded transition",
  "half-full boundary above 8192",
  "second half-full boundary",
  "wide int64",
  "safe int64",
  "selected input",
  "NULL group",
  "zero charges",
] as const;

/** Complete prepared hash output credit survives reclaim until it is consumed or released. */
export const HASH_PREPARED_CREDIT_REACH = [
  "reserved credit is not a live buffer",
  "credit consumed once",
  "unused released before wait",
] as const;

export const HASH_OUTPUT_CREDIT_REACH = [
  "reclaim after prepare",
  "unused capacity reclaimed",
  "PG exact output",
  "cancel funded output",
  "nullable membership",
  "all charges returned",
] as const;

/** Logical aliases own independent frame data, never source or another column. */
export const RESULT_ALIAS_FRAME_REACH = [
  "independent backing allocations",
  "consumer aliases isolated",
  "dedicated aliases copy",
  "dictionary delta",
  "wide numeric clone",
  "cancel blocked",
  "exact values",
  "selected order",
  "float bits",
  "all charges returned",
] as const;

/** Full numeric sorts preserve SQL order and budget/borrow lifetimes on both physical paths. */
export const COLUMNAR_SORT_REACH = [
  "memory handed over with the rows",
  "small stable merge",
  "large LSD",
  "stable ties",
  "selected input",
  "float peers",
  "wide int64",
  "safe int64",
  "null keys",
  "nullable dictionary payload",
  "asc",
  "desc",
  "first",
  "last",
  "fallback replay",
  "fallback reclaim fence",
  "external spill",
  "eligible direct input spills",
  "arrival refusal",
  "sort scratch refusal",
  "abort fence",
  "direct abort fence",
  "resolved readiness preserves deadline",
] as const;

/** Full-scan shared windows: the default and override must cover cold and resident reads. */
/** A scan over a store whose reads cost transactions, under any budget (exec/table-scan.ts). */
export const SCAN_READ_AHEAD_REACH = [
  "pages read ahead",
  "several pages in one read",
  "refusal beside pages read ahead",
  "completed under a tight budget",
  "refused with and without read-ahead",
  "row demand",
] as const;

export const SCAN_WINDOW_RESIDENCY_REACH = [
  "default cold",
  "default resident",
  "default mixed",
  "explicit cold",
  "explicit resident",
  "explicit mixed",
  "disabled",
] as const;

/** Short byte keys must keep boundary, collision, dictionary and slice laws. */
export const JOIN_SHORT_KEY_REACH = [
  "view hash",
  "source byte offset",
  "source offset base",
  "empty",
  "one byte",
  "63 bytes",
  "64 bytes",
  "65 bytes",
  "long fallback",
  "flat",
  "dictionary",
  "reordered selection",
  "collision mismatch",
  "duplicate chain",
  "due hash yield",
  "due comparison yield",
  "zero charges",
] as const;

export const JOIN_SHORT_SQL_REACH = [
  "empty",
  "63 bytes",
  "64 bytes",
  "65 bytes",
  "80 bytes",
  "UTF8",
  "inner",
  "left",
  "right",
  "full",
  "semi",
  "anti",
  "mark",
  "residual ON",
  "null-safe",
  "flat",
  "dictionary",
  "minimum-grant spill",
] as const;

/** Descriptor reuse across scan phases, endpoint page spans and residency changes. */
export const OUTPUT_CLASS_SCAN_REACH = [
  "bucket bounded scan",
  "exact bounded scan",
  "bounded padding",
] as const;

export const OUTPUT_CLASS_REACH = [
  "exact output",
  "bucketed output",
  "charged zero padding",
] as const;

export const SCAN_SHAPE_REACH = [
  "sparse NULLs in every layout",
  "recycled native bytes",
  "512 B raw page",
  "2 KiB raw page",
  "same page span",
  "narrower page span",
  "release gap",
  "reload gap",
  "owned and borrowed",
  "gather same endpoints",
  "gather across unloaded gap",
  "dictionary",
  "plain varlen",
  "mixed safe integers",
  "all null",
  "all valid",
  "int128 mixed scales",
] as const;

/** One verified page-span lookup across repeated scan planning phases. */
export const SCAN_SHAPE_LOOKUP_REACH = [
  "safe integers",
  "wide integers",
  "same endpoint pages",
] as const;

/** BOOL's Uint8-backed keys exercise the direct table's full logical domain. */
export const JOIN_BOOLEAN_REACH = [
  "inner",
  "left",
  "right",
  "full",
  "semi",
  "anti",
  "mark",
  "TRUE only",
  "FALSE only",
  "both",
  "NULL",
  "empty",
  "direct",
  "hashed",
  "released",
] as const;

/** PostgreSQL bags through both the certified float table and rejected build domains. */
export const JOIN_INTEGRAL_FLOAT_REACH = [
  "dense direct",
  "sparse words",
  "nonintegral words",
  "special words",
  "nullable words",
  "null-safe words",
  "null-free null-safe words",
  "safe bound direct",
  "unsafe integral words",
  "duplicate zero",
  "rounded fractional miss",
  "NaN miss and match",
  "mark scratch",
] as const;

/** Column-store appends of NULL constant columns (all-NULL or a join's unread column). */
export const COLUMN_STORE_REACH = [
  "null constant",
  "varlen null constant",
  "null constant spans a whole word",
  "selected null constant",
  "narrow rows keep full chunks",
  "wide rows take fewer rows per chunk",
  "very wide rows take the smallest chunk",
  "chunk dropped behind the reader",
  "reset with several chunks",
] as const;

/** next/exec/column-store-need.test.ts: rows a store took with exactly the bytes it asked for. */
export const COLUMN_STORE_NEED_REACH = [
  "row from vectors with exactly its need",
  "row from another store with exactly its need",
  "new chunk",
  "wide decimal row",
  "existing rows became wide",
  "two columns changed representation in one row",
  "NULL row in a wide column",
  "many rows refused partway",
  "rows refused beside a wide column",
  "wide values given back",
  "two columns widened within their step",
  "arena over half of its target",
] as const;

/** next/exec/large-row-steps.test.ts: operators whose rows are large beside their room. */
export const LARGE_ROW_STEP_REACH = [
  "join",
  "join of several spilled partitions",
  "join padded its unmatched rows",
  "join with wide decimals",
  "top rows of a window",
  "window value of another row",
  "window default of another column",
  "sort",
  "a step borrowed the progress lane",
  "growth refused",
] as const;

/** Empty input and NULL-only keys do not invoke RANGE's sign-checking support function. */
export const WINDOW_OFFSET_STARTUP_REACH = [
  "resident",
  "streamed",
  "empty",
  "NULL only",
  "NULL 22004",
  "NaN accepted",
  "negative accepted",
  "PRECEDING",
  "FOLLOWING",
  "aggregate",
  "navigation",
  "released",
] as const;

/** A terminal result adopts authorized dedicated output, never a page or pooled slab. */
export const RESULT_OWNED_REACH = {
  equality: "source and transferred values equal with returned charges",
  cache: "no cache or pooled page buffer transferred",
  adopt: "dedicated result frame charge held until credit",
  copy: "unmarked foreign selected or capped input copied",
  refusal: "terminal dedicated refusal falls back to exact borrowed output",
  capped: "capped dictionary copied beside adopted fixed buffers",
  dictCodes: "source decodes an admitted dictionary to owned codes",
  dictFlat: "source decodes a refused dictionary to owned UTF-8",
} as const;

export const ORDERED_SET_MEMORY_REACH = [
  "single group",
  "many groups",
  "multiple ordered calls",
  "percentile_cont",
  "percentile_disc",
  "mode",
  "cancelled append",
  "pending bytes retained",
  "backpressure",
  "task clock",
  "real clock",
  "spill",
  "zero leak",
] as const;

/**
 * Scalar NUMERIC + and − whose operands fit 128 bits after alignment, judged by PG. Credited only
 * for a single-row batch, where that row is the kernel's addTo call.
 */
export const NUMERIC_128_BIT_BOUNDARY_REACH = [
  "add past 2^127",
  "add below -2^127",
  "subtract past 2^127",
  "subtract below -2^127",
  "result exactly -2^127",
  "result exactly 2^127 - 1",
  "aligned operand past 2^126",
  "operand -2^127",
  "x - (-2^127) with x >= 0",
] as const;

/** NUMERIC arithmetic over every tier, with the int128 tier's ends (−2^127 among them). */
export const NUMERIC_TIERS_REACH = [
  "-2^127 in / or %",
  "-2^127 in / or %, not flat",
  "-2^127 in / or % beside NaN or Infinity",
] as const;

/**
 * Scalar NUMERIC *, / and % at the limb kernels' boundaries (multiplyTo's overflow, divideTo's
 * estimate, correction and rounding), judged by PG for single-row batches only.
 */
export const NUMERIC_MUL_DIV_LIMB_REACH = [
  "product past 2^127",
  "negative product past 2^127",
  "product within 2^120 of the limit",
  "modulo quotient past 2^50",
  "modulo estimate above the quotient",
  "modulo estimate below the quotient",
  "capped division estimate above the quotient",
  "capped division estimate below the quotient",
  "capped division exactly half way",
  "capped division by 2^125 or more",
  "capped division with twice the remainder past 2^127",
  "capped dividend scale past 1000",
  "capped division quotient past 2^53",
  "wide dividend by zero",
] as const;

/** PostgreSQL numeric_round across storage tiers, vector forms, scales and precision limits. */
export const NUMERIC_ROUND_REACH = [
  "safe precision boundary",
  "sixteen-digit reduction",
  "special NULL wins",
  ...Array.from({ length: 26 }, (_, index) => `scale ${String(index - 5)}`),
  "safe",
  "int64",
  "int128",
  "wide",
  "flat",
  "dictionary",
  "constant",
  "selected",
  "all rows",
  "null input",
  "null scale",
  "null garbage",
  "unselected garbage",
  "positive",
  "negative",
  "positive tie",
  "negative tie",
  "NaN",
  "Infinity",
  "-Infinity",
  "1000-digit precision",
  "largest integer precision",
  "high scale clamp",
  "low scale clamp",
  "overflow",
  "reused output",
  "uniform input",
] as const;

/** Calendar units and active-vector paths for timestamp DATE_TRUNC in fixed UTC. */
export const DATE_TRUNC_REACH = [
  "microseconds",
  "milliseconds",
  "second",
  "minute",
  "hour",
  "day",
  "week",
  "month",
  "quarter",
  "year",
  "decade",
  "century",
  "millennium",
  "timestamp",
  "timestamptz",
  "flat",
  "dictionary",
  "constant",
  "selected",
  "all rows",
  "null garbage",
  "NULL unit",
  "unselected garbage",
  "safe tier",
  "int64 tier",
  "infinity",
  "before epoch",
  "int64 precision",
  "aliases or invalid units",
  "rows",
  "22008",
  "22023",
  "0A000",
] as const;

/** SQL output functions preserve temporal fields and only evaluate active non-NULL rows. */
export const TEMPORAL_TEXT_REACH = [
  "date",
  "timestamp",
  "timestamptz",
  "interval",
  "flat",
  "dictionary",
  "constant",
  "selected",
  "all rows",
  "sparse nonascending selection",
  "NULL garbage",
  "constant NULL",
  "unselected garbage",
  "safe timestamp",
  "wide timestamp",
  "infinities",
  "BC",
  "mixed signs",
] as const;

/** Native date/timestamp differences preserve PG interval fields, strictness and errors. */
export const TEMPORAL_SUB_REACH = [
  "date",
  "timestamp",
  "timestamptz",
  "flat",
  "dictionary",
  "constant",
  "selected",
  "all rows",
  "strict NULL",
  "constant NULL",
  "unselected garbage",
  "safe timestamp",
  "wide timestamp",
  "rows",
  "22008",
  "infinite interval refused",
  "positive infinity refused",
  "negative infinity refused",
] as const;

/** The same FLOAT8 input stream must keep its order across every batch partition. */
export const FLOAT_SUM_BOUNDARIES_REACH = [
  "batch 1",
  "batch 17",
  "batch 511",
  "batch 2048",
  "unequal boundaries",
  "stable group sorting",
  "input-order updates",
  "zero cancellation",
  "unit cancellation",
  "5000 groups",
] as const;

/** Cancellation must retain I/O credit until settlement, without a late publish or borrow leak. */
export const EXCEPT_LIFECYCLE_REACH = [
  "append",
  "read",
  "output",
  "borrow returned",
  "cleanup",
  "no work after abort",
  "I/O fence",
] as const;

export const EXACT_STEP_REACH = [
  "active",
  "queued",
  "cancelled",
  "drained",
  "default",
  "private",
] as const;

export const EXACT_FAST_REACH = [
  "private window",
  "private fallback",
  "private exact",
  "ordinary window",
  "ordinary fallback",
  "ordinary exact",
  "released",
] as const;

/** JSON extraction frames retain scan order and prepaid workspace across physical encodings. */
export const JSON_FRAME_REACH = [
  "flat",
  "dictionary",
  "constant",
  "forward selection",
  "reverse selection",
  "NULL and inactive garbage",
  "prepaid workspace",
  "released borrow",
] as const;

/** Every JSON navigation phase consumes the same worker task budget, even zero-length tokens. */
export const JSON_SCAN_BUDGET_REACH = [
  "closing stack",
  "empty-string negative index",
  "empty-string positive index",
  "shared clock",
] as const;

/** Wide JSON projections resume the suspended column instead of replaying completed columns. */
export const JSON_PROJECTION_REACH = [
  "one column",
  "many columns",
  "64 columns",
  "linear evaluation",
  "returned charges",
] as const;

/** Native interval ordering uses PG's 30-day month comparison, with exact wide fields. */
export const INTERVAL_COMPARE_REACH = [
  "flat",
  "dictionary",
  "constant",
  "sparse",
  "selected",
  "strict comparison",
  "NULL-safe comparison",
  "NULL",
  "infinity",
  "30-day month equality",
  "wide exact microseconds",
  "returned charge",
] as const;

/** Binary carry directory stays bounded and traverses spill pages in append order. */
export const RECURSIVE_TAPE_REACH = [
  "one page",
  "power-of-two carry",
  "ragged roots",
  "FIFO rows",
  "corruption refusal",
  "bounded metadata",
  "returned bytes",
] as const;

/** Native calendar operations use full-range integer fields, never a millisecond Date. */
export const CALENDAR_VECTOR_REACH = [
  "flat",
  "dictionary",
  "constant",
  "add",
  "subtract",
  "NULL",
  "infinity",
  "wide microseconds",
  "PG error",
  "exact text",
  "returned charge",
] as const;

/** One interval over a batch of dates or timestamps (`calendar-add-pglite.test.ts`). */
export const CALENDAR_BATCH_REACH = [
  "timestamp",
  "date",
  "numbers",
  "exact",
  "months",
  "NULL",
  "selected rows",
  "every row",
  "values",
  "PG error",
] as const;

/** Every in-flight I/O/consumer borrow outlives cancellation and precedes resource release. */
export const RECURSIVE_LIFECYCLE_REACH = [
  "append",
  "read",
  "consumer",
  "append failure",
  "read failure",
  "consumer failure",
  "consumer throw",
  "abort before push",
  "streaming step",
  "repeated step",
  "borrow fence",
  "fault cleanup",
  "synchronous throw",
  "returned all bytes",
] as const;

/** A legacy sort waits only before owning its progress step; another holder can finish. */
export const SORT_PROGRESS_LOANS_REACH = [
  "legacy shared reserve",
  "no overlapping loan",
  "first sort holds complete merge",
  "second sort waits unloaned",
  "both sorts complete",
  "waiting sort cancelled",
  "PG exact mixed payload",
  "released all resources",
  "numeric first key",
  "text first key",
  "multi-run wide merge",
  "null payload",
  "misaligned spill reads",
  "grouped boundary row",
  "global top-k boundary row",
  "moving wide fields",
  "many short output columns",
  "short rows after a wide row",
  "small row step before input",
  "repaid before source readiness",
  "backend buffering refused loan credit",
] as const;

/** JSONB numeric spelling exercises both exponent signs, trailing scale and exact coefficients. */
export const JSONB_NUMBER_REACH = [
  "negative",
  "positive",
  "zero",
  "negative exponent",
  "positive exponent",
  "zero exponent",
  "long scale",
  "short scale",
] as const;

/** Canonical traversal keeps decoded key ordering/last duplicates through nested containers. */
export const JSONB_CANONICAL_REACH = [
  "flat object",
  "nested array",
  "nested object",
  "deep nesting",
  "duplicate aliases",
  "decoded UTF8 keys",
  "beyond float precision",
  "negative exponent",
  "positive exponent",
] as const;

/** Completed prefixes and unread suffixes partition a selected stream across repeated cuts. */
export const JSONB_CONTINUATION_REACH = [
  "completed prefix",
  "current row",
  "unread suffix",
  "multiple growth cuts",
  "source opened once",
  "selection",
  "dense",
  "dictionary",
  "flat",
  "unequal boundaries",
] as const;

/** A cut may checkpoint retaining ancestors, never a finishing descendant or a sibling. */
export const JSONB_PARENT_REACH = [
  "left arm",
  "right arm",
  "retaining window supported",
  "unary/EXCEPT supported",
  "descendant excluded",
  "sibling excluded",
] as const;

/** A blocking unary consumer delivers preceding rows before their saved terminal data error. */
export const JSONB_DEFERRED_REACH = [
  "arithmetic error",
  "JSON error",
  "limit 0",
  "limit 1",
  "limit 2",
  "growth",
  "no growth",
] as const;

/** Dedicated sorting outputs move to result ownership without weakening SQL ordering. */
export const SORT_TRANSFER_REACH = [
  "dedicated output",
  "foreign reclassification",
  "pure projection",
  "nulls and NaNs",
  "asc",
  "desc",
] as const;

/** Encoded text remains a code gather, with exact cross-page payload identities. */
export const SORT_DICTIONARY_REACH = [
  "genuine dictionaries",
  "local code rebasing",
  "stable dictionary identity",
  "NULL payload",
  "UTF8 payload",
  "wide int64 payload",
  "asc",
  "desc",
  "byte hash collision",
  "appended dictionary prefix",
  "raw octets",
  "codebook bound",
  "mixed encoding interned",
  "dictionary after plain stretch",
  "selected plain rows",
  "plain stretch past codebook bound",
  "constant batch interned",
  "exact codebook bound",
  "direct route over mixed payload",
  "borrow-only receiver",
] as const;

/** Exact compact ordering words preserve all keys and require proof before omitting suffixes. */
export const SORT_COMPRESSION_REACH = [
  "ordered suffix proof",
  "shuffled suffix retained",
  "composite packing",
  "tuple ranks",
  "probe bound",
  "explicit tied IDs",
  "LSD threshold",
  "above threshold",
  "float peers",
  "wide int64",
  "NULL keys",
  "hash collision",
  "one word",
  "word boundary",
  "asc",
  "desc",
  "rank cap stays packed",
  "first excess tuple goes direct",
  "fifth digit stays packed",
  "direct stable peers",
  "direct nulls first",
  "direct nulls last",
  "direct descending",
  "direct opposed digits",
  "direct nullable descending nulls first",
  "direct nullable descending nulls last",
  "late suffix inversion stays packed",
  "direct words are not copied",
] as const;

/** Native buffers change accounts exactly once, including failed adoption and frame credit. */
export const SORT_TRANSFER_ACCOUNTING_REACH = [
  "adopt",
  "refuse",
  "cancel",
  "error",
  "loan",
  "loan credit stays at source",
  "single owner after readiness",
  "single owner before publication",
  "irreversible detach",
  "operator close with live frames",
  "multiple source chunks",
] as const;

/** Actual result frames retain exact dictionary values across source close and spill replay. */
export const SORT_DICTIONARY_LIFETIME_REACH = [
  "resident union frames",
  "actual spill and merge",
  "union replay under reclaim",
  "stable wire id and delta",
  "local dictionary codes",
  "NULL text",
  "UTF8 text",
  "exact wide int64",
  "after source close",
  "earlier frames detached",
  "asc",
  "desc",
  "PG full output",
] as const;

/** Every prefix of a multi-column transfer is safe to cancel or fail, before or after prior credit. */
export const SORT_TRANSFER_FAILURE_REACH = [
  "error",
  "cancel",
  "zero columns",
  "interior prefix",
  "all columns",
  "first frame",
  "later frame",
  "wide int64",
  "nullable validity",
  "single owner every step",
  "source close before credit",
  "idempotent credit",
  "non-finite payload",
  "dictionary header before failure",
] as const;

/** Bounded ranking preserves PostgreSQL row-count ranks and complete boundary peers. */
export const WINDOW_TOPK_REACH = [
  "row_number",
  "rank",
  "rank gaps",
  "boundary peers",
  "all peers without ORDER BY",
  "NULL keys",
  "non-finite keys",
  "wide int64",
  "C text partitions",
  "unpartitioned",
  "empty input",
  "selected dictionary",
  "ascending",
  "descending",
  "NULLS FIRST",
  "NULLS LAST",
  "compaction",
  "spill",
  "frame fallback",
  "raw rejection",
  "zero resources",
] as const;

export const WINDOW_TOPK_LIFECYCLE_REACH = [
  "append",
  "read",
  "consumer",
  "charged until settlement",
  "closed waits",
  "all peers spill",
  "queued loan cancellation",
  "complete legacy step refused",
  "zero resources",
] as const;

/** next/exec/window-transfer.test.ts: the routes and ends whose batches were counted back. */
export const WINDOW_TRANSFER_REACH = [
  "top rows",
  "grouped rows",
  "sort",
  "finished",
  "cancelled before a push",
  "cancelled in a push",
  "spill failed",
  "a row store threw",
  "top rows refused",
  "top rows refused, then top rows took",
  "top rows refused, then top rows refused",
  "grouped rows refused",
  "grouped rows refused, then top rows took",
  "grouped rows refused, then top rows refused",
  "a push after the end",
] as const;

/** Native retaining-parent continuation and ownership histories. */
export const RETAINED_JOIN_REACH = [
  "build cut",
  "probe cut",
  "resident",
  "spilled",
  "retired direct float",
  "replayed spilled float",
  "multiple cuts",
  "NULL keys",
  "duplicates",
  "keyless residual",
  "ON residual",
  "right/full match bits",
  "zero resources",
] as const;

/** Native retaining-parent continuation and ownership histories. */
export const RETAINED_WINDOW_REACH = [
  "two cuts",
  "peer groups",
  "nonassociative floats",
  "spilled prefix",
  "zero resources",
  "selected dictionary input",
  "NULL partition/order keys",
  "RANGE peers and lag",
  "non-finite floats",
  "multichunk grouped prefix",
  "generated multichunk prefix",
  "lazy grouped cut",
  "lazy columnar cut",
  "lazy general cut",
] as const;

/** Native retaining-parent continuation and ownership histories. */
export const RETAINED_PARENT_IO_REACH = [
  "join",
  "window",
  "append",
  "read",
  "cancel fence",
  "fault cleanup",
  "close drains both owners",
  "close once after failure",
  "task deadline",
  "abort task resumption",
  "reclaim waits for checkpoint",
  "top-k window",
] as const;

/** The same ancestry law applies to JSON and aggregate producers, independent of live callbacks. */
export const RETAINING_GRAPH_REACH = [
  "JSON producer",
  "aggregate producer",
  "join ancestor",
  "window ancestor",
  "EXCEPT ancestor",
  "left path",
  "right path",
  "descendant excluded",
  "sibling excluded",
  "no retaining ancestor",
] as const;

export const COLUMNAR_CHECKPOINT_REACH = [
  "reclaim waits for replay",
  "cancel retains replay credit",
  "sealed full prefix",
  "zero resources",
] as const;

/** The bounded ranking store under refused allocations (next/exec/window-topk-refusal.test.ts). */
export const TOPK_REFUSAL_REACH = [
  "integer batch refused",
  "exact decimal refused",
  "buffered batch refused",
  "refused with rows held",
  "compacted",
  "compaction refused",
  "evicted",
] as const;

/** Top-k is sufficient state before a cut; generic restore must preserve its peer prefix. */
export const RETAINED_TOPK_REACH = [
  "rank",
  "row_number",
  "fast before cut",
  "empty cut",
  "nonempty cut",
  "two cuts",
  "compacted prefix",
  "generated compacted prefix",
  "spilled prefix",
  "peer ties",
  "NULL keys",
  "no order",
  "selected dictionary",
  "zero resources",
  "zero-payload rows",
  "zero-payload grouped",
  "zero-payload general",
  "zero-payload stream",
  "zero-payload grouped stream without cut",
  "zero-payload multichunk",
] as const;

export const JSONB_KEY_CURSOR_REACH = [
  "decoded UTF8 key lengths",
  "same-length byte order",
  "escaped Unicode aliases",
  "supplementary Unicode aliases",
  "control and syntax keys",
  "last duplicate in generated order",
  "constant-space key traversal",
  "exact PostgreSQL",
  "zero resources",
] as const;

/** Exact NUMERIC partials and winners: supported shapes plus every certificate fallback. */
export const NUMERIC_FIXED_REACH = [
  "fixed",
  "selected",
  "nulls",
  "unsafe",
  "int64",
  "int64 negative",
  "int64 exact",
  "int64 boundaries",
  "int64 carry overflow",
  "int64 batch attempted",
  "int128",
  "wide",
  "mixed",
  "special",
  "dictionary",
  "constant",
  "many groups",
  "full batch",
  "batch winners once per group",
  "saved prefix before suffix",
  "PGlite exact",
  "zero charges",
] as const;

/** Negative declared scales expand the stored integer coefficient. */
export const NUMERIC_COEFFICIENT_BOUND_REACH = [
  "negative scale",
  "ordinary update",
  "fused admission",
  "PGlite exact",
  "zero charges",
] as const;

export const NUMERIC_FIXED_CHARGE_REACH = [
  "sum",
  "min",
  "max",
  "charged before construction",
  "zero charges",
] as const;

export const INTEGER_QUOTIENT_REACH = [
  "power-of-10000 divisor",
  "wide signed numerator",
  "terminating safe quotient",
  "recurring safe quotient",
  "unsafe scaled remainder",
  "safe numerator edge",
  "first inexact Number numerator",
] as const;

/** PG float transitions across frames and spill pages, including errors before later specials. */
export const WINDOW_FLOAT_REACH = [
  "signed zero",
  "overflow",
  "special values",
  "float4",
  "page boundaries",
  "sum",
  "avg",
  "resident",
  "streamed",
  "22003",
  "unused prefix overflow",
  "exclusion fragments",
] as const;

/** Window transition errors belong to demanded output frames, including early consumers. */
export const WINDOW_FLOAT_DEMAND_REACH = [
  "resident",
  "streamed",
  "sum",
  "avg",
  "LIMIT",
  "OFFSET",
  "error after demand",
  "error within demand",
  "NaN after overflow",
  "cursor close",
  "batch boundary",
] as const;

export const WINDOW_SHIFT_DELIVERY_REACH = [
  "resident",
  "streamed",
  "lag",
  "lead",
  "NULL values",
  "page boundary",
  "default after demand",
  "plain default",
  "plain offset",
  "multiple functions",
  "multiple partitions",
  "error before demand",
  "negative offset",
  "zero offset",
  "NULL offset",
  "offset larger than partition",
] as const;

/** Volatile defaults execute exactly once for each demanded out-of-range target. */
export const WINDOW_VOLATILE_DEFAULT_REACH = [
  "lag",
  "lead",
  "resident",
  "streamed",
  "zero demand",
  "OFFSET",
  "no default evaluation",
  "default evaluation",
  "dictionary offset validity",
  "volatile offset with non-volatile default",
  "non-volatile offset with volatile default",
  "multiple functions",
  "multiple partitions",
] as const;

/** Window output gathered from partitions of mixed sizes (exec/window.ts `#packed`). */
export const WINDOW_PACKING_REACH = [
  "a streamed partition",
  "one row per partition",
  "small partitions only",
  "small and large partitions",
  "rows from the sort operator",
  "rows from the grouped sort",
  "the grant at its minimum",
  "a blocked consumer",
  "a lazy default",
  "a column default",
  "small limit stops early",
  "a large partition short of memory after small ones",
] as const;

/** Peer flags refused room while a partition is gathered (exec/window-flags-memory.test.ts). */
export const WINDOW_FLAGS_REACH = [
  "refused, then streamed",
  "refused, then spilled",
  "kept, sort path",
  "kept, grouped path",
] as const;

/**
 * next/exec/window.test.ts: frames served although the row's peer group does not fit, with small
 * groups after it or not; frames that need the whole group; and, over small groups, a start that
 * is still unknown when the next rows are read.
 */
export const WINDOW_PEERS_REACH = [
  ...["rows", "groups", "range"].flatMap((unit) => [
    `${unit}, later groups`,
    `${unit}, a large second group`,
    `${unit}, start past the end`,
  ]),
  ...["no-others", "current-row", "group", "ties"].flatMap((exclude) => [
    ...["rows", "groups", "range"].map((unit) => `${unit}, ${exclude}`),
    `from the start, ${exclude}`,
  ]),
  "refused",
] as const;

export const STAR_EDGE_REACH = ["ready", "blocked", "cancel", "map-error", "push-error"] as const;

export const LIKE_REACH = [
  "like",
  "ilike",
  "negated",
  "values",
  "escape error",
  "flat",
  "constant",
  "dictionary",
  "selected",
  "null-arg",
  "null-pattern",
  "C",
  "POSIX",
  "unicode scalar",
  "no escape",
  "unicode escape",
  "derived pattern",
  "derived match",
  "trailing escape after prefix",
  "underscores past text end",
  "supplementary substitution",
  "empty text before percent",
  "E0 lead substitution",
  "same-width substitution",
  "escape ends percent run",
  "percent retry over 4-byte text",
  "exhausted text before trailing percent",
  "retry at pattern end",
  "garbage before text",
  "percent after underscores",
  "U+FFFF escape",
] as const;

/** Star-proof eligibility of a LIKE pattern, judged by whether PostgreSQL can raise for it. */
export const LIKE_SAFE_REACH = [
  "safe",
  "unsafe",
  "raises in PG",
  "literal",
  "null literal",
  "column",
  "similar",
  "unsupported collation",
  "pad changes escape pairing",
  "U+FFFF escape accepted",
  "escaped multibyte before dangling escape",
] as const;

/** Pressure restore sizes each owned slot independently, in its original position. */
export const OWNED_PARAMETER_COLUMN_BOUNDS_REACH = [
  "independent slot bounds",
  "original slot order",
  "phase binding bounds",
] as const;

export const JSON_PART_REACH = [
  "short float",
  "float with an exponent",
  "special float",
  "single float",
  "small numeric",
  "small numeric in a wide column",
  "numeric declined",
  "special numeric",
  "wide integer",
  "escaped text",
  "long text",
  "JSON document",
  "JSONB document",
  "NULL value",
  "flat vector",
  "constant vector",
  "dictionary vector",
  "no room, then room",
  "array element",
] as const;

export const JSONB_SYNC_REACH = [
  "canonical text",
  "reordered keys",
  "duplicate keys",
  "escaped key",
  "exponent",
  "malformed input declined",
  "no room",
] as const;

export const JSONB_MEMBERS_REACH = [
  "a scan for each member",
  "one window for the object",
  "several windows an object",
  "nested windows",
  "escaped key",
  "long keys",
  "every slice due",
] as const;

/** Regular expressions over bytes against the NFA (next/exec/kernels/regex-bytes.test.ts). */
export const REGEX_BYTES_REACH = [
  "no match",
  "later match",
  "empty match",
  "groups",
  "group not matched",
  "word boundary",
  "newline-sensitive",
  "match past ASCII",
  "program too long",
] as const;

export const VALUE_COUNTS_REACH = [
  "small group",
  "used again",
  "table freed after a long group",
  "ended in a batch",
  "values left in the batch",
] as const;

export const DECIMAL_AVERAGES_REACH = [
  "zero",
  "negative",
  "negative with a zero word",
  "one number",
  "above 53 bits",
  "above 64 bits",
  "more than 16 places",
  "exact half",
] as const;

export const JSON_BLOB_REACH = [
  "multiple native pages",
  "forward byte order",
  "zero resources",
] as const;

export const JSON_BLOB_LIFETIME_REACH = [
  "pending visitor",
  "close waits",
  "visitor fault",
  "visitor resumes",
  "zero resources",
] as const;

export const JSON_RECORD_WIDTH_REACH = [
  "copy after seal",
  "first field bound",
  "second field bound",
  "append does not shrink bounds",
  "exact restored bytes",
  "UTF8 fields",
  "ASCII fields",
  "zero resources",
] as const;

/** Finished rows on their way to a checkpoint, alone or in batches (next/exec/row-batch.test.ts). */
export const JSON_ROW_BATCH_REACH = [
  "batched",
  "not batched",
  "many columns",
  "many text columns",
  "copied, then more rows",
  "small rows and others",
  "streamed from memory",
  "streamed from a file",
  "NULL",
  "wide number",
  "large value",
  "no rows",
] as const;

/** Finished groups handed on in batches (next/exec/row-batch.test.ts). */
export const ROW_OUTPUT_REACH = [
  "batches",
  "no room for a batch",
  "a large row between small ones",
] as const;

/** Byte-valued array group equality borrows one encoded element at a time. */
export const JSON_BYTE_ARRAY_GROUP_REACH = [
  "text",
  "bytes",
  "enum",
  "0 dimensions",
  "1 dimensions",
  "2 dimensions",
  "same",
  "value",
  "bounds",
  "shape",
  "null",
  "redundant bitmap equality",
  "NULL elements",
  "NULL arrays",
  "exact PG equality",
] as const;

/** Independent histories retain the streamed ring's exact capacity boundary under coverage. */
export const WINDOW_RING_GROWTH_CASES = [
  { rows: 16_383, state: "below 16384 rows" },
  { rows: 16_384, state: "at 16384 rows" },
  { rows: 16_385, state: "above 16384 rows" },
  { rows: 30_000, state: "original 30000-row partition" },
] as const;

export const AGG_CALL_PREFIX_REACH = [
  "MIN",
  "MAX",
  "ASCII",
  "UTF8",
  "nonempty saved value",
  "encoded framing excluded",
  "one exact loan",
  "PG suffix exact",
  "zero charges",
] as const;

export const AGG_SORT_WORKSPACE_REACH = [
  "value sort",
  "ordinal sort",
  "exact arena",
  "rounded arena",
  "page output",
  "arena output",
  "owner correction propagated",
  "metadata retained",
] as const;

export const PROJECTION_SPLIT_REACH = [
  "adaptive to ordinary",
  "multi-row prefix",
  "dense",
  "sparse",
  "exact values",
  "one evaluation",
  "no payload allocation",
  "held borrow",
  "cancel wait",
  "error once",
] as const;

export const PROJECTION_PEAK_REACH = [
  "fitting first",
  "ordinary second",
  "no peak increase",
] as const;

export const EXPRESSION_ERROR_REACH = [
  "denied prefix error",
  "single row",
  "full batch",
  "filter",
  "target list",
  "pinned competitor",
  "ordinary",
  "emitted prefix",
  "first row error",
  "division first",
  "overflow first",
  "lazy COALESCE CASE",
] as const;

export const BYTE_GROWTH_REACH = [
  "key denial split",
  "funded transition",
  "dictionary",
  "flat",
  "single key",
  "compound keys",
  "selected",
  "large then small",
  "zero",
] as const;

export const HASH_PARENT_PEAK_REACH = [
  "2 keys",
  "3 keys",
  "4 keys",
  "8 keys",
  "16 keys",
  "dictionary",
  "flat",
  "selected",
  "dense",
  "unequal widths",
  "later batch",
  "parent peak",
  "zero",
] as const;

export const FTS_SCAN_PRESSURE_REACH = [
  "competing grant",
  "spill",
  "df union",
  "backpressure",
  "exact scores",
  "drained",
] as const;

export const FTS_QUERY_REACH = [
  "static query source",
  "bounded terms",
  "UTF16 truncation",
  "charged metadata",
  "constant parsed once",
  "drained",
] as const;

/** A fixed-width hash pass with nothing but its minimum (next/exec/agg/hybrid-fixed-minimum.test.ts). */
export const HYBRID_FIXED_MINIMUM_REACH = [
  "groups set aside",
  "groups set aside through the least buffers",
  "a large dictionary",
  "refused below its minimum",
  "a bool key",
  "an int32 key",
  "an int64 key",
  "a float32 key",
  "a float64 key",
  "a date key",
  "a time key",
  "a timestamp key",
  "a uuid key",
] as const;

export const CONCAT_SLICE_REACH = ["complete", "cancel", "bitmap yield", "zero"] as const;

export const TEXT_OUTPUT_SLICE_REACH = [
  "funded decode",
  "complete",
  "before decode yield",
  "cancel",
  "redundant sign bytes",
  "zero",
] as const;

export const TRIGGER_AFTER_QUEUE_REACH = [
  "spilled pages",
  "append during drain",
  "cancel continuation",
  "FIFO order",
  "wide IDs exact",
  "empty",
  "one row",
  "multiple blocks or rows",
  "fixed metadata and ordinary credit",
  "zero ownership",
] as const;

export const TRIGGER_QUEUE_READ_REACH = [
  "actual competing-credit loan",
  "progress returned before continuation",
  "directory carry",
  "one page",
  "wide scalar IDs",
  "ordinary IDs",
  "zero ownership",
] as const;

export const TRIGGER_BINDING_REACH = [
  "unique repeated bindings",
  "release before body",
  "unrequested payload unread",
  "exact native buffers",
  "PG typed body value",
  "zero ownership",
  "flat",
  "constant",
  "dictionary",
  "NULL",
  "fragmented UTF8",
  "decimal safe",
  "decimal int64",
  "decimal int128",
  "decimal wide",
  "wide int64",
  "timestamp microseconds",
] as const;

export const TRIGGER_BINDING_LAYOUT_REACH = [
  "SQL array",
  "interval",
  "UUID",
  "decimal NaN",
  "decimal Infinity",
  "decimal -Infinity",
  "exact admitted boundary",
  "NULL payload ignored",
  "live payload",
  "flat",
  "constant",
  "dictionary",
] as const;

/** Repeat-tracker cache eviction and identity domains; generated b5c6 histories. */
export const MODIFY_TARGET_SET_REACH = [
  "evicted leaf",
  "repeated target",
  "separate tables",
  "wide row identity",
  "fixed charged envelope",
  "complete cleanup",
  "all in memory",
  "evicted from more leaves",
] as const;

/** Create/write/read borrows survive cancellation until the backend returns. */
export const MODIFY_TARGET_CANCEL_REACH = [
  "create",
  "append",
  "read",
  "borrow fenced",
  "idempotent cleanup",
] as const;

export const EXEC_CALL_LIST_REACH = [
  "empty",
  "ordinary",
  "above native argument limit",
  "nullable maximum",
  "parameter maximum and sum",
  "structural key maximum",
  "aggregate lane maximum",
] as const;

export const NATIVE_PARAMETER_REACH = [
  "clock",
  "no clock",
  "NULL",
  "int64 exact",
  "timestamp exact",
  "numeric exact",
  "payload",
  "fixed",
  "FTS alias",
  "zero ownership",
] as const;

export const NATIVE_PARAMETER_VALIDATION_REACH = [
  "count",
  "clock slot",
  "FTS slot",
  "shape",
  "type",
  "int64 bound",
  "int32 bound",
] as const;

export const PROJECTION_ARRAY_STEP_REACH = [
  "CASE",
  "COALESCE",
  "dense",
  "sparse",
  "one source",
  "exact encoding",
  "no payload allocation",
  "nondefault bounds",
  "element NULL",
] as const;

export const RESULT_PACK_INT64_REACH = [
  "BIGINT",
  "INTERVAL",
  "NUMERIC",
  "flat",
  "constant",
  "dictionary",
  "sparse",
  "part of a batch",
  "all numbers",
  "a value needs a bigint",
  "only a NULL row's leftover needs a bigint",
] as const;

export const RESULT_JOIN_INT64_REACH = [
  "TIMESTAMPTZ",
  "INTERVAL",
  "parts of numbers",
  "parts of bigints",
  "numbers beside bigints",
  "a part's last rows left out",
  "copied whole",
  "all numbers",
  "a value needs a bigint",
] as const;

export const PIPELINE_ABORT_WAIT_REACH = [
  "already aborted",
  "abort during wait",
  "producer rejects",
  "producer resolves",
  "pending producer",
  "settled producer",
  "original cancellation reason",
] as const;

export const PARAMETER_UTF8_REACH = [
  "one byte",
  "two bytes",
  "three bytes",
  "four bytes",
  "lone high",
  "lone low",
  "pair crosses 8192",
  "pair before 8192",
  "pair after 8192",
  "mixed slots",
  "null slot",
  "enum slot",
  "text first",
  "text middle",
  "text last",
  "sizing and binding yield",
  "short write",
  "zero retained",
] as const;

/** S1 encoded scan COUNT: semantic and admission states, each reached by committed seeds. */
export const ENCODED_SCAN_REACH = [
  "encoded count without value vectors",
  "metadata refusal uses ordinary batches",
  "empty selection",
  "nulls",
  "visibility",
  "sparse selection",
  "dense selection",
  "multiple logical steps",
  "dictionary validity without expansion",
  "close returns all credit",
  "pure column remap",
  "shared sum and average",
  "missing column uses complete ordinary step",
  "nested duplicate-column bindings",
] as const;

/** S1 real encoded page reductions; inspected physical paths, not generator labels. */
export const ENCODED_PAGE_VALUES_REACH = [
  "plain int32",
  "FOR u8",
  "FOR u16",
  "delta checkpoints",
  "plain float",
  "scaled float",
  "float patches",
  "nulls",
  "repeated positions",
  "selected input order",
  "all-null page",
  "constant page",
  "contiguous range",
  "delta zero-width",
  "delta u16",
  "scaled zero-width",
  "scaled u8",
  "scaled u16",
  "scaled u32",
] as const;

/** Ordered float8pl demand and prefix preservation for raw encoded pages. */
export const ENCODED_PAGE_FLOAT_ERRORS_REACH = [
  "positive overflow",
  "negative overflow",
  "infinity first",
  "NaN first",
  "signed zero",
  "repeated positions before failure",
  "plain payload error transitions",
  "scaled payload error transitions",
  "all-valid error transitions",
  "nullable error transitions",
] as const;

/** Reader-legal u32 FOR/delta int32 pages which the size-choosing writer does not emit. */
export const ENCODED_PAGE_WIDE32_REACH = [
  "FOR u32",
  "delta u32",
  "signed modulo wrap",
  "nullable FOR",
  "duplicate positions",
  "contiguous range",
] as const;

/** COUNT cannot hide a demanded safe-number corruption or inspect an unselected scalar. */
export const ENCODED_COUNT_VALIDATION_REACH = [
  "declined before count transition",
  "demanded unsafe value refused",
  "unselected unsafe value remains undemanded",
  "wide lane retains direct count",
  "int64",
  "decimal",
  "interval",
] as const;

/** A metadata-only eligibility probe agrees with the scan splitter without payload reads. */
export const PUSHDOWN_ELIGIBILITY_REACH = [
  "int16",
  "int32",
  "int64 safe",
  "float32",
  "float64",
  "float32 from f64",
  "float64 from f32",
  "date",
  "timestamp",
  "timestamptz",
  "time",
  "bool",
  "int64 wide",
  "numeric safe",
  "numeric int64",
  "numeric int128",
  "numeric wide",
  "numeric NaN",
  "numeric Infinity",
  "numeric -Infinity",
  "text",
  "bytes",
  "uuid",
  "interval",
  "json",
  "jsonb",
  "array",
  "enum",
  "locator",
  "compare",
  "flipped",
  "in",
  "negated in",
  "is null",
  "parameter",
  "and",
  "mixed and",
  "or",
  "empty and",
  "null literal",
  "nonnull literal",
  "empty literal",
  "mismatched layout",
  "missing column",
  "C collation",
  "non C collation",
  "residual filter",
  "accepted pushdown",
  "no payload reads",
  "text compare nonC",
  "text IN nonC",
  "null IN member accepted",
  "null compare residual",
] as const;

/** Flat TEXT batches intern keys in one loop and grow exactly as the per-row route. */
export const FLAT_BYTE_BATCH_REACH = [
  "nonzero offset base",
  "ordinary frozen lookup",
  "partial selection",
  "hash collision",
  "pinned competitor",
  "second batch",
  "NULL then flat",
  "dictionary then flat",
  "independent backing",
  "reversed selection",
  "duplicates",
  "unique growth",
  "unaligned view",
  "UUID36",
  "hash boundary",
  "zero charges",
] as const;

/** Native flat byte grouping retains exact PG results after a denied growth spills. */
export const FLAT_BYTE_PG_REACH = [
  "PG exact",
  "pinned 8 MiB",
  "spill",
  "later pass",
  "selection",
  "NULL",
  "non-NULL flat",
  "UUID36 width",
  "zero state and spill",
] as const;

/** next/exec/parameters.test.ts: array parameters bound in slices against one piece. */
export const ARRAY_SLICED_BIND_REACH = [
  "accepted",
  "longer than one piece",
  "null past the first piece",
  "nested",
  "refused past the first piece",
] as const;

/** next/exec/parameters.test.ts: NUMERIC runs bound as batches against one slot at a time. */
export const DECIMAL_RUN_BIND_REACH = [
  "accepted",
  "run",
  "run past the batch bound",
  "run broken by an ineligible value",
  "special in a run",
  "wide in a run",
  "refused inside a run",
  "refused before a run",
] as const;

/** NUMERIC parameters from a client's numbers and text, against numeric_in and its typmod. */
export const NUMERIC_CLIENT_BIND_REACH = [
  "number",
  "text",
  "special",
  "typmod",
  "unconstrained",
  "negativeScale",
  "rounded",
  "beyondSafe",
  "fieldOverflow",
  "formatOverflow",
  "infiniteTypmod",
  "syntax",
] as const;

/** One compiled numeric → NUMERIC cast evaluated over a history of batches. */
export const DECIMAL_CAST_HISTORY_REACH = [
  "selection",
  "constant",
  "NULL",
  "typmod",
  "unconstrained",
  "negativeScale",
  "tie",
  "refused",
  "batch after refusal",
  "finite where a special was",
  "widened after a selected safe row",
  "safe after wide",
  "special with wide",
] as const;

/**
 * Range joins at the operator (next/exec/join-range.test.ts): every kind against the nested-loop
 * oracle, resident and spilled, sorted before, during and never.
 */
export const RANGE_JOIN_OPERATOR_REACH = [
  "inner",
  "left",
  "right",
  "full",
  "semi",
  "anti",
  "keyless",
  "keyed",
  "one bound",
  "two bounds",
  "stabbing bounds",
  "sorted build order",
  "sorted before the probe",
  "sorted during the probe",
  "spilled",
  "chunked",
  "NULL operand",
  "resumed run",
  "a run put in build order",
] as const;

/**
 * Either-or joins at the operator (next/exec/join-either.test.ts): an OR of equalities in every
 * kind against the nested-loop oracle, resident and spilled, looked up before, during and never.
 */
export const EITHER_JOIN_OPERATOR_REACH = [
  "inner",
  "left",
  "right",
  "full",
  "semi",
  "anti",
  "keyless",
  "keyed",
  "two arms",
  "three arms",
  "two equalities in an arm",
  "another condition in an arm",
  "grouped before the probe",
  "grouped during the probe",
  "spilled",
  "chunked",
  "NULL operand",
  "a pair of several arms",
  "resumed group",
  "oldest rows first",
  "oldest rows first with index",
] as const;

/**
 * next/exec/window-pglite.test.ts: RANGE frames with offsets PostgreSQL refuses for some rows.
 * "start first" and "end first": one bound has a negative offset and the other a long one, and
 * the frame's readers begin at that bound. "overflow": the offset takes a key of the data past
 * the timestamp range. "late date": a date past it.
 */
export const WINDOW_FAULT_REACH = [
  ...["answered", "22008", "22013"],
  ...["start first, 22008", "start first, 22013", "end first, 22008", "end first, 22013"],
  ...["overflow, answered", "overflow, 22008", "overflow, 22013"],
  ...["late date, 22008"],
] as const;

/** next/exec/cte-rows.test.ts: where the rows of a CTE are kept, and what its readers do. */
export const CTE_ROWS_REACH = [
  "no rows",
  "in memory",
  "on scratch pages",
  "some rows of a batch",
  "reads beside another",
  "a reader stops early",
  "a reader fails",
  "no room for a reader",
] as const;

/** next/exec/join-pglite.test.ts: spilled join paths compared with PostgreSQL across caps and shapes. */
export const JOIN_SPILL_PRESSURE_REACH = [
  "more than one spill level",
  "chunked single-key partitions",
  "NULL keys spilled",
  "build side swapped",
  "zero-growth spill",
  "cancelled spill",
  "wide right unmatched blocked growth",
  "wide full output blocked growth",
  "wide left output blocked growth",
  "pool empty before close",
] as const;

/** next/exec/agg/byte-growth.test.ts: dictionary and constant values in variable-width aggregates. */
export const AGG_DICTIONARY_CONST_REACH = [
  "dictionary min/max",
  "constant min/max",
  "dictionary single_value",
  "constant single_value",
  "tight compacting growth",
  "batch split on tight state",
  "smaller output batches",
  "spilled dictionary groups",
  "zero balances",
] as const;

/** next/exec/join-replay-passes.test.ts: the spilled joins whose replays were counted. */
export const JOIN_REPLAY_PASS_REACH = [
  "inner spilled",
  "left spilled",
  "right spilled",
  "full spilled",
  "semi spilled",
  "anti spilled",
  "mark spilled",
  "more chunks than partitions",
  "a replay found its step's room",
  "a replay borrowed for its step",
  "a partition split again",
  "text on the probe side only",
  "rows of one key in chunks",
  "compact buffers in chunks",
  "an output left pairs for the next one",
] as const;

/** next/exec/join-source-order.test.ts: the joins whose match order was checked. */
export const JOIN_SOURCE_ORDER_REACH = [
  "wide rows of the build side spilled",
  "wide rows of the probe side spilled",
  "a partition split again",
  "pages of the build side with wide rows went on whole",
  "pages of the probe side with wide rows went on whole",
  "joined in chunks",
  "compact buffers spilled",
] as const;

/** next/exec/join.test.ts: joins of 2-16 columns a side (with 128-bit NUMERIC) under refused growth. */
export const JOIN_WIDE_PRESSURE_REACH = [
  "swapped partition",
  "chunked fallback",
  "pair-batch path",
  "decimal 128-bit upgraded",
  "16+ columns spilled",
  "INNER JOIN",
  "LEFT JOIN",
  "RIGHT JOIN",
  "FULL JOIN",
] as const;

/** next/exec/turns.test.ts: plans of operators that read their inputs in turn. */
export const TURNS_REACH = [
  "less than the operators' sum",
  "a turn ended",
  "memory went back before the plan ended",
  "stopped in the middle",
] as const;

/** next/testing/direct-unique-join-pglite.test.ts: direct unique-index join probe-and-emit. */
export const DIRECT_UNIQUE_JOIN_REACH = [
  "left unique direct",
  "inner unique direct",
  "null probe keys",
  "all-null probe batch",
  "duplicate probe keys",
  "unmatched probe keys",
  "empty right table",
  "recent update and delete",
  "delete and reinsert same key",
  "stored and memory mixed",
  "residual condition",
  "composite unique key",
  "fallback over probe budget",
  "mid-stream fallback",
  "tight cap 22-32 MiB",
  "added column default fallback",
  "duplicate locator fallback",
  "empty right inner skip probe",
] as const;
