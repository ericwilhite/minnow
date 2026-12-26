/** Declared reach states for next/owner campaigns. */

export const FRAME_PACING_REACH = [
  "flat aliases",
  "dictionary aliases",
  "wide arrays counted once",
  "distinct backing",
  "transferred payload",
] as const;

/** Root scalar registries have a fixed charged directory independent of row/event count. */
export const REGISTRY_DIRECTORY_REACH = [
  "evicted records",
  "overwritten records",
  "separate namespaces",
  "wide IDs",
  "max safe ID",
  "missing record",
  "fixed metadata",
  "one spill file",
  "descriptor count above cap",
  "zero ownership",
] as const;

export const REGISTRY_DIRECTORY_IO_REACH = [
  "create",
  "append",
  "read",
  "external cancellation",
  "close cancellation",
  "charge survives I/O",
  "zero ownership",
] as const;

export const REGISTRY_DIRECTORY_FAULT_REACH = [
  "create",
  "append",
  "read",
  "checksum",
  "structure",
  "close failure",
  "failure poisons further work",
  "zero ownership",
] as const;

export const REGISTRY_DIRECTORY_ALLOCATION_REACH = [
  "first allocation",
  "partial construction",
  "denied before allocation",
  "zero ownership",
] as const;

export const REGISTRY_DIRECTORY_OWNER_REACH = [
  "same row different tables",
  "wide table ID",
  "max safe table ID",
  "over-cap descriptors spill",
  "zero ownership",
] as const;

export const REGISTRY_FRAGMENT_REACH = [
  "empty",
  "exact fragment",
  "ragged fragment",
  "payload larger than scratch",
  "bounded copy and I/O",
  "task clock per fragment",
  "one file across payloads",
  "replay without ref list",
  "zero ownership",
] as const;

export const REGISTRY_FRAGMENT_IO_REACH = [
  "create",
  "append",
  "read",
  "fill",
  "clock",
  "external cancellation",
  "close cancellation",
  "zero ownership",
] as const;

export const REGISTRY_FRAGMENT_CORRUPTION_REACH = [
  "checksum",
  "header",
  "cycle",
  "truncated",
  "oversized",
  "fractional",
  "bounded reads",
  "zero ownership",
] as const;

export const REGISTRY_SCALAR_REACH = [
  "bool",
  "i32",
  "f32",
  "f64",
  "int64",
  "fixed16",
  "interval",
  "varlen",
  "decimal",
  "decimal safe",
  "decimal int64",
  "decimal int128",
  "decimal wide",
  "flat",
  "constant",
  "dictionary",
  "NULL",
  "non-NULL",
  "payload above scratch",
  "wide coefficient above fragment",
  "zero ownership",
] as const;

export const NATIVE_PRIMARY_IMAGE_WIDTH_REACH = [
  "insert",
  "update",
  "NULL",
  "non-NULL",
  "empty",
  "small",
  "above fragment",
  "constraint rollback",
  "accepted row",
  "writer prepared before lease",
  "zero ownership",
] as const;

export const REGISTRY_IMAGE_SIZING_REACH = [
  "insert",
  "update",
  "delete",
  "NULL",
  "non-NULL",
  "empty",
  "small",
  "above fragment",
  "no payload read",
  "no admission",
  "constant ownership",
  "foreign root refused",
  "continued full read",
  "zero ownership",
] as const;

export const REGISTRY_IMAGE_SIZING_LIFETIME_REACH = [
  "caller cancellation",
  "close during IO",
  "charge until IO drain",
  "zero ownership",
] as const;

export const REGISTRY_IMAGES_REACH = [
  "INSERT images",
  "UPDATE images",
  "DELETE images",
  "full physical row",
  "projected stable IDs",
  "unread is not NULL",
  "large unrelated payload skipped",
  "duplicate bindings alias",
  "caller source retired",
  "wide row replay",
  "foreign root refused",
  "two files independent of rows",
  "fixed frozen minimum",
  "zero ownership",
] as const;

export const REGISTRY_IMAGES_LIFETIME_REACH = [
  "close waits lease",
  "lease charge survives close",
  "caller cancels prepare",
  "close cancels prepare",
  "zero ownership",
] as const;

export const REGISTRY_IMAGES_IO_REACH = [
  "close cancels read",
  "caller cancels read",
  "charge survives payload IO",
  "no read after cancel",
  "zero ownership",
] as const;

export const REGISTRY_TARGET_REACH = [
  "parent swap captures",
  "updated once",
  "multiple physical versions",
  "deleted target skipped",
  "same row different tables",
  "wide IDs",
  "empty range replay",
  "foreign root refused",
  "one file across ranges",
  "over-cap targets",
  "fixed metadata",
  "zero ownership",
] as const;

export const REGISTRY_TARGET_IO_REACH = [
  "caller cancellation",
  "close cancellation",
  "input return fenced",
  "pending input remains charged",
  "zero ownership",
] as const;

export const REGISTRY_IMAGES_WIDE_REACH = [
  "capture scratch prepaid",
  "signed wide coefficient",
  "wide source retired",
  "projected wide payload skipped",
  "exact tier and scale",
  "zero ownership",
] as const;

export const REGISTRY_COMMAND_REACH = [
  "root budget 1",
  "body budget 0",
  "terminal budget -1",
  "three live frames",
  "retired command refused",
  "incremental action uniqueness",
  "separate reference cursor",
  "immutable RI replay",
  "retired RI refused",
  "wide row IDs",
  "spilled accepted rows",
  "fixed metadata",
  "zero ownership",
] as const;

export const REGISTRY_COMMAND_IO_REACH = [
  "caller cancellation",
  "close cancellation",
  "verification IO fenced",
  "metadata remains paid",
  "zero ownership",
] as const;

export const REGISTRY_IMAGES_WORKSPACE_REACH = [
  "many wide columns",
  "shared decode scratch",
  "exact retained buffers",
  "negative coefficients",
  "positive coefficients",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_CHECK_REACH = [
  "resident sources",
  "published sources",
  "unique 23505",
  "primary 23505",
  "missing parent 23503",
  "valid reference",
  "NULL reference skipped",
  "NULL key skipped",
  "valid command",
  "obsolete version skipped",
  "root prepaid cursor",
  "image released before progress",
  "projected unrelated payload",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_ACTION_CHECK_REACH = [
  "root checkpoint already passed",
  "earlier actions passed",
  "new action uniqueness before later error",
  "resident sources",
  "published sources",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_CHECK_LIFETIME_REACH = [
  "image gone before wait",
  "close cancellation",
  "caller cancellation",
  "pending progress remains paid",
  "no cursor after cancellation",
  "zero ownership",
  "capture close",
  "capture cancellation",
] as const;

export const NATIVE_COMMAND_CHECK_CONSTRUCTION_REACH = [
  "digit scratch fault",
  "key buffer fault",
  "offset buffer fault",
  "output buffer fault",
  "private account restored",
  "zero ownership",
] as const;

export const NATIVE_PRIMARY_REACH = [
  "insert",
  "update",
  "delete",
  "key swap",
  "PG immediate swap refused",
  "product swap deferred PG control",
  "resident sources",
  "published sources",
  "no admission with image lease",
  "no legacy deferred queues",
  "whole statement rollback",
  "NOT NULL",
  "CHECK",
  "command uniqueness",
  "later callback failure",
  "root end once",
  "zero ownership",
] as const;

export const NATIVE_PRIMARY_OWNERSHIP_REACH = [
  "insert",
  "update",
  "delete",
  "conflicts",
  "DDL",
  "prepared end",
  "foreign command",
  "retired command",
  "forged preparation",
  "no unchecked mutation",
  "zero ownership",
] as const;

export const NATIVE_PRIMARY_LIFETIME_REACH = [
  "close waits native reservation",
  "retirement during reservation",
  "no mutation after await",
  "prepared credit retired",
  "zero ownership",
] as const;

export const NATIVE_PRIMARY_ADMISSION_REACH = [
  "native growth queued",
  "competing credit retained",
  "operation cancellation",
  "cancel completes at admission boundary",
  "same transaction continues",
  "zero ownership",
] as const;

export const NATIVE_PRIMARY_OWNER_CLOSE_REACH = [
  "resident source",
  "published source",
  "pending callback fenced",
  "rollback waits callback",
  "prefix pin retired by rollback",
  "native primary charge retained",
  "zero ownership",
] as const;

export const NATIVE_PRIMARY_END_FENCE_REACH = [
  "resident source",
  "published source",
  "end callback fenced",
  "cancelled end cannot succeed",
  "rollback after fence",
  "charge retained until callback",
  "zero ownership",
] as const;

export const NATIVE_PRIMARY_CLOSE_FAULT_REACH = [
  "async callback fault",
  "immediate callback fault",
  "native rollback despite fault",
  "metadata refunded after fence",
  "original callback fault retained",
  "zero ownership",
] as const;

export const REGISTRY_COMMAND_TARGET_REACH = [
  "three live commands",
  "table isolation",
  "command isolation",
  "reused frame",
  "ancestor survives child",
  "cold bitmap revisit",
  "neighbor bits and block boundary",
  "wide native ID",
  "zero native ID",
  "one shared file",
  "constant metadata",
  "zero ownership",
] as const;

export const REGISTRY_COMMAND_TARGET_PIN_REACH = [
  "boundary1",
  "boundary2",
  "boundary3",
  "boundary4",
  "one final target",
  "no accepted mutation",
  "zero ownership",
] as const;

export const REGISTRY_COMMAND_TARGET_FENCE_REACH = [
  "cancel",
  "retire",
  "close",
  "cancel on final await",
  "retire on final await",
  "close on final await",
  "close retains metadata through IO",
  "no accepted mutation",
  "zero ownership",
] as const;

export const NATIVE_ACTION_UNIQUE_REACH = [
  "entry",
  "id",
  "resident",
  "published",
  "one action",
  "two actions",
  "three actions",
  "shared command token",
  "native23505 before later22012",
  "atomic rollback",
  "zero ownership",
] as const;

export const NATIVE_BOUNDARY_REACH = [
  "id",
  "entry",
  "forged",
  "retired",
  "foreign",
  "invalid before effects",
  "retired action refused",
  "command retired and reused",
  "budget-1",
  "budget0",
  "budget1",
  "zero ownership",
] as const;

export const NATIVE_BOUNDARY_FENCE_REACH = [
  "follow",
  "image",
  "check",
  "action",
  "caller cancels root",
  "undelivered lease released",
  "reentrant close shares fence",
  "IO fence before credit return",
  "zero ownership",
] as const;

export const NATIVE_BOUNDARY_LISTENER_REACH = [
  "external signal",
  "root signal",
  "no settled listener history",
  "constant metadata",
  "zero ownership",
] as const;

export const NATIVE_BOUNDARY_REFERENCE_REACH = [
  "published",
  "resident",
  "native missing parent23503",
  "native parent exists",
  "command end checkpoint",
  "zero ownership",
] as const;

export const NATIVE_BOUNDARY_NESTING_REACH = [
  "one live frame",
  "two live frames",
  "three live frames",
  "RI preserves budget-1",
  "outer action drain refused before child effects",
  "zero ownership",
] as const;

export const NATIVE_BOUNDARY_IMAGE_CANCEL_REACH = [
  "projected lease",
  "full lease",
  "released before boundary close",
  "zero ownership",
] as const;

/** The staged native primary capability must preserve ordinary FTS undo/WAL semantics. */
export const NATIVE_PRIMARY_FTS_REACH = [
  "insert",
  "update",
  "delete",
  "commit",
  "rollback",
  "savepoint",
  "published",
  "resident",
  "undo and WAL",
  "reopen",
  "zero ownership",
] as const;

/** RI inputs seal full OLD-key child identities with fixed metadata and one native cursor. */
export const NATIVE_CHILD_CAPTURE_REACH = [
  "current prefix",
  "published",
  "resident",
  "empty",
  "matching OLD",
  "multiple cursor fills",
  "spilled target directory",
  "NEW differs",
  "fixed metadata",
  "released cursor",
  "zero ownership",
] as const;

/** Native row ranges coalesce inside one command, retaining exactly one funded FTS flag. */
export const NATIVE_COMMAND_UNDO_REACH = [
  "commit",
  "rollback",
  "savepoint",
  "root/body/nested",
  "reused frame slots",
  "returned parent command",
  "ordinary insert flags",
  "coalesced same-command rows",
  "zero ownership",
  "sequential bodies reuse frame",
] as const;

/** Follow preparation cannot advance or borrow native uniqueness/reference check positions. */
export const REGISTRY_THREE_CHECKPOINT_REACH = [
  "unique",
  "followTargets",
  "references",
  "follow before references",
  "references before follow",
  "wide IDs",
  "small IDs",
  "incremental prefixes",
  "no completed-prefix replay",
  "fixed metadata",
  "zero ownership",
] as const;

export const PUBLIC_CLIENT_BINDING_REACH = [
  "int32 input",
  "float64 input",
  "int64 input",
  "empty input",
  "validity word boundary",
  "terminal success beats abort",
  "no-effect reason and unknown effect",
  "cursor metadata abort reason",
] as const;

export const PUBLIC_CURSOR_CONCURRENCY_REACH = [
  "abort all reads settle",
  "close all reads settle",
  "two calls",
  "many calls",
] as const;

/** Original follow capture follows each successful incremental unique checkpoint. */
export const NATIVE_BOUNDARY_FOLLOW_REACH = [
  "root preparation",
  "uniqueness before capture",
  "same token later rows",
  "successful action preparation",
  "failed uniqueness skips capture",
  "multiple actions",
  "budget-1",
  "budget0",
  "budget1",
  "zero ownership",
] as const;

/** Deferred original follow targets bind by immutable action ID, not a resident rowset map. */
export const REGISTRY_FOLLOWING_REACH = [
  "published",
  "resident",
  "original key swap targets",
  "no recapture",
  "immutable queued descriptor",
  "incremental same-token work",
  "independent FK reference failure",
  "fixed metadata",
  "zero ownership",
] as const;

/** Follow input cancellation must fence native IO before its prepaid metadata retires. */
export const REGISTRY_FOLLOWING_LIFETIME_REACH = [
  "unprepared",
  "retired",
  "corrupt",
  "cancel",
  "close",
  "published",
  "resident",
  "paid pending capture",
  "no retained image lease",
  "zero ownership",
] as const;

/** Full native OLD payload capture stays inside source/image ownership. */
export const NATIVE_PREFIX_IMAGES_REACH = [
  "single-row native sizing",
  "source progress admission",
  "fragmented payload",
  "small payload",
  "published",
  "resident",
  "NULLs",
  "non-null",
  "wide decoder tier",
  "native decoder tier",
  "full physical order",
  "no legacy copies",
  "source retired before replay",
  "zero ownership",
] as const;

/** Payload capture fences native source/preparation work before retiring root scratch. */
export const NATIVE_PREFIX_IMAGES_LIFETIME_REACH = [
  "reentrant capture",
  "reentrant close shares fence",
  "prepare",
  "payload",
  "phase",
  "fault",
  "synchronous close",
  "external close",
  "caller cancellation",
  "published",
  "resident",
  "paid pending work",
  "source loan repaid",
  "zero ownership",
] as const;

/** Complete native RI payload inputs remain replayable through mutations and handle retirement. */
export const NATIVE_CHILD_INPUT_REACH = [
  "shared files",
  "empty",
  "nonempty",
  "many inputs",
  "resident",
  "published",
  "fragmented payload",
  "small payload",
  "complete before continuation",
  "replay after mutation",
  "retired handle",
  "images survive retirement",
  "foreign handle",
  "fixed metadata",
  "zero ownership",
] as const;

export const NATIVE_CHILD_INPUT_FENCE_REACH = [
  "IO fault",
  "between rows",
  "payload IO",
  "phase change",
  "caller cancellation",
  "external close",
  "pending metadata",
  "no partial handle",
  "source retired",
  "zero ownership",
] as const;

/** RI image proposals preserve canonical OLD and share unchanged fragmented payloads. */
export const REGISTRY_DERIVED_REACH = [
  "insert NEW",
  "linked parent scalar",
  "owned scalar",
  "published",
  "resident",
  "NULL replacement",
  "value replacement",
  "reverse replacements",
  "ordered replacements",
  "large shared payload",
  "small shared payload",
  "no payload copy",
  "canonical OLD",
  "successive derivations",
  "zero ownership",
] as const;

export const NATIVE_PARENT_KEY_REACH = [
  "removed parent",
  "retained parent",
  "resident",
  "published",
  "primary",
  "secondary",
  "changed",
  "unchanged",
  "parent present",
  "parent absent",
  "NULL OLD",
  "NULL NEW",
  "zero ownership",
] as const;

export const NATIVE_RI_RESTRICTION_REACH = [
  "resident",
  "published",
  "restrict",
  "noAction",
  "empty children",
  "referenced",
  "replacement parent",
  "no replacement",
  "end failure",
  "end success",
  "zero ownership",
] as const;

export const NATIVE_INFORMATIONAL_CAPTURE_REACH = [
  "resident",
  "published",
  "empty",
  "matching",
  "large unrelated payload",
  "small payload",
  "projected memory source",
  "fixed metadata",
  "zero ownership",
] as const;

export const NATIVE_PREFIX_FIXED_STEP_REACH = [
  "published",
  "resident",
  "payload",
  "empty payload",
  "64MiB competing credit",
  "zero ownership",
] as const;

export const PREPAID_QUERY_REACH = [
  "resident metadata",
  "no recipe",
  "many parts",
  "few parts",
  "loan",
  "idle transfer",
  "no hold and wait",
  "zero ownership",
] as const;

export const NATIVE_PREFIX_WIDE_STEP_REACH = [
  "memory source",
  "stored source",
  "64MiB",
  "128MiB",
  "complete ordinary retry",
  "pin and decoder retired",
  "no reserve loan",
  "exact payload",
  "zero ownership",
] as const;

export const NATIVE_PREFIX_WIDE_LIFETIME_REACH = [
  "cancel",
  "close",
  "no producer pin or credit",
  "metadata fenced through admission",
  "zero ownership",
] as const;

export const FOLLOW_UNIQUE_ALLOCATION_REACH = [
  "frames1",
  "frames2",
  "frames3",
  "denied before buffers",
  "granted and released once",
  "zero native charge",
] as const;

export const NATIVE_PREFIX_MINIMUM_REACH = [
  "published",
  "resident",
  "payload",
  "empty payload",
  "protected compound minimum at 32MiB",
  "no pin across funding",
  "exact PostgreSQL payload",
  "zero ownership",
] as const;

export const NATIVE_PREFIX_MINIMUM_LIFETIME_REACH = [
  "logical mutation rejected",
  "cancelled funding",
  "publication retry preserves prefix",
  "wider funding boundary",
  "initial funding boundary",
  "zero ownership",
] as const;

export const NATIVE_PREFIX_POINT_RECIPE_REACH = [
  "owner-charged publication retention",
  "published",
  "resident",
  "second chunk",
  "third chunk",
  "exact selected row",
  "zero ownership",
] as const;

export const NATIVE_PREFIX_OUTPUT_BOUND_REACH = [
  "retained",
  "publication-stable hint",
  "one row",
  "several rows",
  "oversized row",
  "short source below target",
  "all shifted prefixes covered",
  "zero ownership",
] as const;

export const NATIVE_PREFIX_VISIT_REACH = [
  "resident",
  "published",
  "nullable",
  "nonnullable",
  "exact selected operands",
  "no output image copy",
  "no source at funding",
  "zero ownership",
] as const;

/**
 * `localClone` against `structuredClone` (next/owner/local-clone.test.ts): an own `"__proto__"`
 * key must stay an own property of the copy, whether it holds a primitive or an object (plain
 * assignment would drop the one and set the copy's prototype to the other).
 */
export const LOCAL_CLONE_REACH = [
  "own __proto__ key holding a primitive",
  "own __proto__ key holding an object",
] as const;
