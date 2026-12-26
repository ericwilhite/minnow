/**
 * Declared reach for a generated campaign.
 *
 * A generated suite enforces its laws only in the states its histories actually enter. A run can
 * pass any number of seeds and still check nothing where a law matters: the generator never
 * produced a matching UPDATE, every fault hit a missing row, every live delivery was a full
 * re-run. Counting passing runs does not show that; seed 1349451771 in regression-seeds.json is
 * the case where it did not.
 *
 * A campaign declares the states its laws depend on. Each history (a seed's plan, a fast-check
 * run) starts with `beginHistory()` and calls `reach(state)` when it enters one. After the
 * campaign, `assertReached()` fails for every declared state fewer than `minimum` histories
 * entered. A history counts once per state however often it enters it.
 *
 * A `MINNOW_SEED` replay checks one history, not the campaign, so the assertion stands aside
 * then; so does a filtered run in which no history ran. The idea and the name are TanStack DB's
 * (`packages/db/tests/oracle-reach.ts`). Like ./seeds.ts, this module is excluded from the
 * published tarball.
 */
/** Explicit whole-database and per-table compaction in the interaction simulator. */
export const INTERACTION_COMPACT_REACH = ["compact-database", "compact-table"] as const;

/** `compact()` beside a parked reader, by the memory the reader leaves (compaction-memory.test.ts). */
export const COMPACTION_MEMORY_REACH = [
  "compact() refused for memory",
  "compact() ran beside the reader",
] as const;

/** next/testing/compaction-generated.test.ts: what the empty memtable an undone write leaves met. */
export const COMPACTION_UNDO_REACH = [
  "rows rewritten after an undone insert",
  "rows rewritten after an undone delete",
  "rows rewritten after an undone update",
  "rows rewritten after a savepoint rollback",
  "rows rewritten after a refused update",
  "inserted right after the rewrite",
  "reopened after the rewrite",
  "compacted with tables only able to flush together",
] as const;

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

/** next/testing/index-change-flush.test.ts: index changes that commit while a flush is writing. */
export const INDEX_CHANGE_FLUSH_REACH = [
  "stored index replaced in one commit behind a flush of older rows",
  "two tables' indexes replaced in one commit behind a flush",
  "index replaced several times behind one flush",
  "index dropped behind a flush",
  "index created behind a flush",
  "rows written after the change, behind the same flush",
  "a flush abandoned for the change",
  "reopened",
] as const;

/** next/testing/index-change-tables.test.ts: tables whose index builds hold one another back. */
export const INDEX_CHANGE_TABLES_REACH = [
  "several tables indexed in two or more commits behind one flush",
  "more than two builds a table waiting",
  "a table emptied by TRUNCATE between index changes",
  "a table dropped and made again between index changes",
  "builds replayed after power loss",
  "flushed beside an open transaction",
  "power lost beside an open transaction",
  "commits not durable yet",
] as const;

/** next/testing/compaction-types-pglite.test.ts: what a compaction did to a table of every type. */
export const COMPACTION_TYPES_REACH = [
  "rows rewritten",
  "a row group moved to a lower place",
  "a column added after its rows",
  "a dropped column",
  "every type indexed",
  "reopened after the rewrite",
] as const;

/** next/testing/maintenance-generated-pglite.test.ts: what its histories met between their writes. */
export const MAINTENANCE_GENERATED_REACH = [
  "store memory",
  "store sim",
  "store opfs",
  "store indexeddb",
  "row groups rewritten",
  "row groups moved lower",
  "row group with deleted rows moved",
  "empty row groups dropped",
  "index runs merged",
  "power loss",
  "old snapshot read",
  "old cursor read",
  "live query read",
  "as many NULLs in a group as a snapshot sees rows",
  "settled beside a reader",
  "reindexed",
  "exported and imported",
  "transaction undone",
  "column added with a default",
  "column added with a computed default",
  "column dropped",
  "full-text index",
  "filter on an indexed column",
] as const;

/** next/exec/kernels/retyped-dictionaries.test.ts: what happened to a dictionary between casts. */
export const RETYPED_REACH = [
  "entries added in place",
  "entries added in a new object",
  "entries replaced",
  "an object used again for other entries",
  "a cast that changes nothing",
  "the same dictionary again",
] as const;

/** next/testing/administration-window.test.ts: what happened beside a command that still ran. */
export const ADMINISTRATION_WINDOW_REACH = [
  "one after another",
  "many at once",
  "a command among many at once",
  "a transaction beside a command",
  "more requests than the window",
  "cancelled behind the window",
  "cancelled after a reconnect",
  "writes in flight at a reconnect",
  "a read asked for again",
  "a read asked for again, few requests",
  "a change not run again",
] as const;

/** next/testing/transaction-window.test.ts: a transaction among other requests of its client. */
export const TRANSACTION_WINDOW_REACH = [
  "a callback transaction",
  "a transaction on the default session",
  "more statements than the window",
  "statements awaited one by one",
  "statements sent in groups",
  "more waiting requests than the window",
  "other transactions wait",
  "beside an open cursor",
  "groups of statements beside a cursor that holds the window",
  "groups of statements beside a cursor that only reads",
  "a lost connection among more than a window",
  "nothing but waiting requests",
  "closed among more than a window",
  "closed while the default session holds the turn",
  "closed among a few",
] as const;

/** next/testing/administration-window.test.ts: what was on its way at a reconnect. */
export const RECONNECT_ORDER_REACH = [
  "an inspection behind a change",
  "a change behind an inspection",
  "nothing reached the old owner",
  "an export begun again",
  "an export lost with its connection",
] as const;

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

/** next/testing/integrity-memory-refusal.test.ts: how a check refused memory ended, and on what. */
export const INTEGRITY_REFUSAL_REACH = [
  "refused some in a row",
  "refused from a request on",
  "went on without the memory",
  "deleted rows",
  "rows still in memory",
] as const;

/** next/testing/catalog-size-limit.test.ts: what passed the limit of a definition, and what did not. */
export const CATALOG_SIZE_REACH = [
  "large default accepted",
  "computed default refused",
  "literal default refused",
  "refused with the columns before it",
  "CREATE TABLE refused",
  "CREATE VIEW refused",
  "SET DEFAULT refused",
  "an index or a check of an almost full table refused",
  "refused in a transaction",
  "reopened",
] as const;

/** `next-cast-order`: values cast between an enum, TEXT and JSON, sorted against PostgreSQL. */
export const CAST_ORDER_REACH = [
  "m::text",
  "s::mood",
  "j::text",
  "LIMIT",
  "window",
  "GROUP BY",
  "DISTINCT ON",
  "ordered aggregate",
  "MIN and MAX",
  "stored",
  "one column as two types",
  "unlabelled text beside a comparison",
  "unlabelled text beside MIN and MAX",
  "unlabelled text beside a join",
  "a row that is read is no label",
] as const;

/** `next-integrity-under-writes`: checkIntegrity() beside a writer that never pauses. */
export const INTEGRITY_UNDER_WRITES_REACH = [
  "transactions committed during the check",
  "roots published during the check",
  "damage reported",
] as const;

/** `next-enum-comparison`: enum comparisons against PostgreSQL. */
export const ENUM_COMPARISON_REACH = [
  "parameter",
  "two columns",
  "equality",
  "order",
  "BETWEEN",
  "IN",
  "IS DISTINCT FROM",
  "CASE and NULLIF",
  "join",
  "aggregates",
  "subquery",
  "rows found",
  "no such label",
  "another type",
  "indexed",
  "UPDATE and DELETE",
  "compacted and reopened",
] as const;

/** next/testing/added-column-defaults-pglite.test.ts: the defaults, and the rows they met. */
export const ADDED_DEFAULT_REACH = [
  "literal default",
  "computed default",
  "default of the statement's time",
  "volatile default on rows",
  "volatile default without rows",
  "NULL default refused by NOT NULL",
  "refused as PostgreSQL refuses it",
  "NOT NULL filled",
  "an array with NULL",
  "no rows",
  "rows in memory",
  "rows stored",
  "rows of the same transaction",
  "ADD COLUMN undone",
  "reopened",
  "compacted",
  "the default of CREATE TABLE",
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

/** next/testing/bulk-write-pglite.test.ts: the bulk paths, what each met, and what it must not. */
export const BULK_WRITE_REACH = [
  "table cleared at once",
  "rows of an index read together",
  "tombstones added together",
  "MERGE clauses written together",
  "whole-table DELETE with a trigger",
  "whole-table DELETE with a child table",
  "whole-table DELETE beside a live query",
  "whole-table DELETE beside an older reader",
  "whole-table DELETE in a transaction",
  "whole-table DELETE with RETURNING",
  "bulk UPDATE beside a live query",
  "bulk UPDATE refused by a CHECK",
  "bulk UPDATE refused by a unique key",
  "savepoint rolled back",
  "transaction rolled back",
  "wide rows",
  "reopened",
] as const;

/** next/testing/wide-text-scan-pglite.test.ts: what met a finished read the scan had no room for. */
export const WIDE_TEXT_SCAN_REACH = [
  "a finished read refused",
  "refused over settled rows",
  "refused over segments as written",
  "refused beside deleted rows",
  "refused under an aggregate",
  "refused with the text projected",
  "refused under a sort",
  "refused under a LIMIT",
  "one step refused with 53200",
  "read values of a megabyte",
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

/** next/testing/recursive-phase-pglite.test.ts: recursive queries beside a step with a phase. */
export const RECURSIVE_PHASE_REACH = [
  "JOIN",
  "LEFT JOIN",
  "FULL JOIN",
  "EXCEPT",
  "UNION",
  "INTERSECT",
  "UNION ALL",
  "with a group",
  "with a window",
  "a phase beside a recursion under a join",
  "a phase beside a recursion under a set",
] as const;

/** next/testing/nested-exists-pglite.test.ts: EXISTS in EXISTS, its faults and equal expressions. */
export const NESTED_EXISTS_REACH = [
  "filter, answered",
  "value, answered",
  "distinct, answered",
  "sort, answered",
  "group, answered",
  "six levels answered",
  "DISTINCT of EXISTS (SELECT *), four levels",
  "DISTINCT of EXISTS (SELECT t.*), four levels",
  "42703",
  "42883",
  "42P01",
  "42P10",
  "a fault five levels in",
  "sort by an equal expression, four levels",
  "group by an equal expression, four levels",
  "sort: a difference four levels in",
  "group: a difference four levels in",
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

/** next/testing/index-build-pglite.test.ts: how an index of existing rows was built, and what met it. */
export const INDEX_BUILD_REACH = [
  "built in memory",
  "built as sorted pieces",
  "pieces merged",
  "pieces of the cap's own bound",
  "unique build of distinct keys",
  "duplicate within a piece",
  "duplicate across pieces",
  "foreign key's support index rebuilt",
  "two builds in one transaction",
  "rows written before the build in its transaction",
  "rows written after the build in its transaction",
  "build undone with its savepoint",
  "build undone with its transaction",
  "built index dropped in its transaction",
  "built table truncated in its transaction",
  "built table dropped in its transaction",
  "written before the build's flush",
  "older reader beside the build",
  "power lost before the build's flush",
  "rebuilt as sorted pieces at open",
  "reopened under a smaller cap",
] as const;

/** next/testing/index-root-generated-1..4.test.ts: what an index was logged on, and what roots it met. */
export const INDEX_ROOT_REACH = [
  "index logged",
  "indexed after its TRUNCATE in one transaction",
  "truncated after its index in one transaction",
  "indexed after all its rows were deleted",
  "indexed in the transaction that made it",
  "indexed under a dropped table's name",
  "several indexes in one transaction",
  "index dropped in the transaction that made it",
  "support index rebuilt by ALTER TABLE",
  "truncated while a build is pending",
  "index dropped while a build is pending",
  "root published below a pending build",
  "root published below the DROP of a table no root had",
  "builds in sorted pieces",
  "rows deleted before the index in the transaction that made their table",
  "keys moved before the index in the transaction that made their table",
  "keys moved and moved back before the index in the transaction that made their table",
  "rows changed under a savepoint rolled back before the index",
  "a key too long for the index deleted before it",
  "indexed in the CREATE TABLE AS transaction that made it",
  "index build replayed under a root whose catalog has it",
  "index build replayed after a close under a root whose catalog has it",
  "covered index build replayed as sorted pieces",
  "index builds replayed",
  "several builds in sorted pieces replayed",
  "several tables' builds in sorted pieces replayed",
  "rows staged for an empty table whose root lacks its index",
  "power lost after the commit",
  "power lost at a storage step",
] as const;

/** next/testing/index-replay-values.test.ts: what an index build replayed at open reads. */
export const INDEX_REPLAY_REACH = [
  "values stored out of line in a group",
  "rows in memory beside groups",
  "rows deleted from a group",
  "several indexes replayed",
  "a read refused memory for its values and a part of a large one",
] as const;

/** next/testing/many-tables-maintenance.test.ts: publications past a writer's resident window. */
export const MANY_TABLES_REACH = [
  "tables' metadata moved together",
  "tables flushed together",
  "tables imported together",
] as const;

/** next/testing/trigger-defaults-pglite.test.ts: where a generated value met a trigger. */
export const TRIGGER_DEFAULT_REACH = [
  "INSERT VALUES",
  "INSERT of one row",
  "INSERT SELECT",
  "INSERT RETURNING",
  "ON CONFLICT DO NOTHING",
  "ON CONFLICT DO UPDATE",
  "ON CONFLICT RETURNING",
  "UPDATE of generated values",
  "UPDATE RETURNING",
  "DELETE RETURNING",
  "MERGE",
  "db.insert",
  "db.upsert",
  "identity column",
  "nextval default",
  "generated column",
  "BEFORE body",
  "AFTER body",
  "body inserts into an identity table",
  "body inserts several rows with defaults",
  "body calls nextval",
  "body calls gen_random_uuid",
  "body updates with gen_random_uuid",
  "body updates with nextval",
  "body reads currval",
  "body shares the statement's sequence",
  "bodies ran in batches",
  "RETURNING in batches",
  "ON CONFLICT in batches",
  "statement ran row by row",
  "batches given up",
  "batches given up with RETURNING",
  "sequence values waited for",
  "refused: a sequence shared with a BEFORE trigger",
  "statement failed",
  "savepoint rolled back",
  "reopened",
] as const;

/** next/testing/trigger-batches-pglite.test.ts: what rows with batched trigger bodies met. */
export const TRIGGER_BATCH_REACH = [
  "bodies run in batches",
  "several batches in one statement",
  "statement with triggers run row by row",
  "several bodies in one statement",
  "INSERT body",
  "INSERT body with several rows",
  "UPDATE body",
  "DELETE body",
  "one row updated by many events",
  "one row updated and deleted",
  "several rows found by one event",
  "text key",
  "NULL key",
  "condition on the event alone",
  "condition on the target",
  "BEFORE body",
  "INSERT event",
  "UPDATE event",
  "DELETE event",
  "rows a CASCADE deletes",
  "rows a SET NULL updates",
  "batch refused by a CHECK",
  "batch refused by NOT NULL",
  "batch refused by a foreign key",
  "batch refused by a division by zero",
  "db.insert of rows",
  "subquery in INSERT",
  "subquery in UPDATE",
  "subquery in DELETE",
  "subquery in a statement refused after all",
  "generated column of a body's table",
  "savepoint rolled back",
  "transaction rolled back",
  "live query",
  "reopened",
] as const;

/** next/testing/referential-batches-pglite.test.ts: explicit foreign-key actions over many rows. */
export const REFERENTIAL_BATCH_REACH = [
  "ON DELETE SET DEFAULT",
  "ON UPDATE CASCADE",
  "ON UPDATE SET NULL",
  "ON UPDATE SET DEFAULT",
  "ON UPDATE RESTRICT, no child",
  "ON UPDATE NO ACTION, no child",
  "ON UPDATE NO ACTION, another row took the key",
  "statement run row by row after all",
  "refused: a key still referenced",
  "refused: a default without its parent",
  "refused by a RESTRICT or a NO ACTION key of two parent indexes",
  "refused by NOT NULL before a key still referenced",
  "refused by a key still referenced before NOT NULL",
  "refused by NOT NULL",
  "refused by a CHECK",
  "refused by a unique key",
  "the default is a key that leaves",
  "children set to the default twice",
  "a key taken before it leaves",
  "keys moved one down",
  "grandchildren",
  "two referencing tables",
  "text key",
  "two-column key",
  "generated column",
  "triggers of the children",
  "children beyond one write",
  "on the ordinary writer, ON DELETE SET DEFAULT",
  "on the ordinary writer, ON UPDATE CASCADE",
  "on the ordinary writer, ON UPDATE SET NULL",
  "on the ordinary writer, ON UPDATE SET DEFAULT",
  "on the ordinary writer, ON UPDATE NO ACTION",
  "on the ordinary writer, ON UPDATE RESTRICT",
  "transaction rolled back",
  "live query",
  "reopened",
] as const;

/** next/testing/key-shift-pglite.test.ts: how parent keys changed hands, and what followed them. */
export const KEY_SHIFT_REACH = [
  "shift up",
  "shift down",
  "swap",
  "rotation",
  "part of the rows",
  "a shared column",
  "two rows would hold one key",
  "all parents together",
  "parent by parent",
  "parent by parent on the ordinary writer",
  "RETURNING",
  "a table that references itself",
  "a composite key",
  "two foreign keys over one column",
  "two foreign keys over two columns",
  "a grandchild",
  "a trigger",
  "refused by the child's own key, parent by parent",
  "two keys over one column",
  "two keys that share a column",
  "a row that two keys change",
  "a child under two tables",
  "accepted by PostgreSQL",
  "accepted by PostgreSQL in two steps",
  "accepted by PostgreSQL, with a trigger",
  "refused by PostgreSQL, with a trigger",
  "refused by a unique key",
] as const;

/** next/testing/referential-order-pglite.test.ts: how the actions of a DELETE ran and ended. */
export const REFERENTIAL_ORDER_REACH = [
  "deleted",
  "refused by RESTRICT",
  "refused by NO ACTION",
  "refused by NOT NULL",
  "refused by a CHECK",
  "run together",
  "run in PostgreSQL's order",
  "refused, and asked again in order",
  "the first rule was another one",
  "a table of its own rows",
  "triggers of the children",
  "a shared column",
  "ask-only chunked refusal",
  "chunked writes",
  "filtered in chunk",
  "mid-chunk barrier",
  "chunk shrunk",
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

/** Ordered hot-key traversal stays linear relative to the legacy input scan. */
export const HOT_KEY_SORT_WORK_STATES = [
  "exact ordered rows",
  "linear stream work",
  "bounded legacy ratio",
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
export const DURABLE_LONG_KEY_REACH = [
  "coherent older profile loaded",
  "older own floor accepted",
  "same manifest reader refusal",
  "WAL-only invalidation",
  "replayed invalidation",
  // #70 round 17 gate, P3-2.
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

export const LEGACY_PARTIAL_TREE_REACH = [
  "partial",
  "no marker",
  "ack only",
  "unknown file",
  "unknown directory",
  "native name directory",
] as const;
export const LEGACY_HELD_WRITER_REACH = ["held", "closed", "I1 blocked", "I2", "I8"] as const;

export const LEGACY_REFUSAL_REACH = {
  opfs: ["O5", "O6", "O7", "O8", "O9", "O10", "O11", "O12", "O13", "sync", "no sync", "pre-marker"],
  idb: ["I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8"],
} as const;

export interface Reach<State extends string> {
  /** Starts one generated history. */
  beginHistory(): void;
  /** The current history entered a declared state. */
  reach(state: State): void;
  /** Records one whole history from the states it entered, ignoring undeclared ones. */
  recordHistory(entered: Iterable<string>): void;
  /** How many histories entered each declared state. */
  counts(): ReadonlyMap<State, number>;
  /** Fails for each declared state that too few histories entered. */
  assertReached(): void;
}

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

export const WIDE_ROW_RECYCLE_STATES = [
  "bounded reservations",
  "charged encoder",
  "complete append",
  "inline wide values",
  "large value boundary",
  "JSONB columns 1",
  "JSONB columns 4",
  "JSONB columns 6",
  "JSONB columns 8",
  "width 16383",
  "width 32767",
  "width 43690",
  "width 65520",
  "width 65537",
  "width 131072",
  "two rows",
  "three rows",
  "validity bitmap",
  "no validity bitmap",
  "exact native readback",
  "exact reopened readback",
  "all charges released",
] as const;

export const KNOWN_ROW_ESTIMATE_STATES = [
  "native bytes identical",
  "bounded hint",
  "long row projection",
] as const;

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

export const SEMI_ANTI_KEY_GROWTH_REACH = [
  "catalogue semi",
  "catalogue anti",
  "more than 8192 right keys",
  "wide correlation",
  "NULL correlation",
  "PG exact",
  "zero resources",
] as const;

/** Capacity errors do not mutate a private progress lane or mask ownership errors. */
export const STEP_LOANS_REFUSAL_REACH = [
  "oversized refused without allocation",
  "ownership violation stays distinct",
  "capacity boundary and retry succeed",
  "abort has precedence",
  "closed has precedence",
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

export const SORT_ADMISSION_ERROR_REACH = [
  "ordinary room exhausted",
  "repeated SQL projection",
  "bounded spill and merge succeed",
  "bounded topN succeeds",
  "computed fields preserved",
  "separate variable sources preserved",
  "fixed-width alias rows exact",
  "tiny variable aliases remain admissible",
  "five aliases",
  "six aliases",
  "ascending alias key",
  "descending alias key",
  "leading marker",
  "interleaved marker",
  "NULL and unequal text rows",
  "cleanup returns all resources",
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

/** Moving an existing allocation changes ownership, never capacity or the progress reserve. */
export const CACHE_TRANSFER_REACH = [
  "at capacity",
  "queued admission unchanged",
  "loan capture refused",
  "ordinary transfer beside loan",
  "both owners close",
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

/** Ownership transitions wait across native publication, while synchronous reservations progress. */
export const STORAGE_MUTATION_REACH = [
  "reservations during publish",
  "abort held",
  "discard held",
  "seal held",
  "transitions drain",
  "audit after interleaving",
] as const;

/** Native record clipping and list reads stay inside the prepaid response/copy allowance. */
export const STORAGE_BOUNDED_IO_REACH = [
  "one boundary response",
  "bounded copy",
  "serial record read",
  "outside bytes preserved",
  "lazy",
  "eager",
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

/** R23.5 inside one coalesced scan window, not only at batch/operator boundaries. */
export const SCAN_WINDOW_PACING_REACH = [
  "multi-read window",
  "immediately resolved storage",
  "timer inside window",
  "cancel message inside window",
  "carried task budget",
  "concurrent follower",
  "follower across later yield",
] as const;

/** Abort stops new backend work, drains started buffers, then permits a fresh scan. */
export const SCAN_WINDOW_CANCEL_REACH = [
  "first native read blocked",
  "later native read blocked",
  "started work remains charged",
  "no backend calls after cancel",
  "signal forwarded to storage",
  "fresh signal retry",
] as const;

/** Closing one participant must not cancel the other readers of a shared read. */
export const SHARED_WINDOW_CLOSE_REACH = [
  "closed jobs omitted",
  "all readers closed",
  "live readers complete",
  "closed suffix",
  "alternating closure",
  "independent cancel signals",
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

/** B9 short byte keys must keep boundary, collision, dictionary and slice laws. */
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

/**
 * A statement refused part way through its rows (next/testing/refused-batch.test.ts, #98 review
 * P1-1): by a NUMERIC past 128 bits or a refused memory charge, in the batch's first memory chunk
 * or a later one, in each transaction mode, and reopened with and without a flush.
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
 * Deterministic work-count bounds and PostgreSQL parity across sort cap sweeps, multi-pass
 * balanced merges, 1-row window partition batching, and ValueStore bulk growth
 * (next/testing/sort-runs-pglite.test.ts).
 */
export const DECIMAL_COMPARE_SCALE_REACH = [
  "equal scale",
  "near scale boundary (diff 64)",
  "far scale exponent bound",
  "far scale negative sign",
  "far scale prefix digits",
  "far scale trailing zeros equal",
  "huge scale zero",
] as const;

export const SORT_RUNS_SWEEP_REACH = [
  "unconstrained numeric batched under tight grant",
  "window fallback batched across cap sweep",
  "multi-pass smallest-first balanced merge",
  "narrow runs collapsed before wide merge",
  "shrunk store chunk batches under partial grant",
  "chunk size restored after grant recovers",
  "pool grow recovers partial grant room",
  "wide numeric multi-column merge without second loan",
  "wide numeric with nulls across 0..100%",
  "narrow 32-column post-reclaim step shrink",
  "unified page budget across types, column counts, and value sizes",
  "spilled output batches stay full-sized across types and widths",
  "multi-column text sort finishes under tight memory",
  "HeldRow.hold pins its step across multi-column varlen growth",
  "compare-mode operand loan repays before spill-page staging",
  "mergeNarrowBatch recounts pageHeld after mid-stage flush",
  "with-ties wide text sort omits spill key and finishes",
  "one-row wide decimal page observed and merged",
  "final merge output reserve prevents second loan",
  "intermediate stage reserve prevents merge loans",
  "two-way merge pin handles oversized wide-decimal runs",
  "single-row window partition batch",
  "single-row window text run past batch boundary",
  "single-row window following-only frame and zero offset",
  "single-row window null text partition reconstructed",
  "window fallback releases grouped metadata early",
  "window text partition order sliced",
  "text partition radix fallback on extending prefix chains",
  "text partition long shared prefix yields by bytes",
  "text partition small group skips shared prefix before insertion sort",
  "text partition radix peels outliers before skipping long shared prefix",
  "mergeSortJob fast paths preserve stability and slice yields",
  "mergeSortJob detects natural descending and ascending runs stably",
  "value store bulk growth under minor dead bytes",
  "group values arena compacts when over half dead",
  "slice yield bound on multi-key and equal-prefix sort",
  "53200 refusal and cancellation with zero balances",
  "pglite exact order and window results",
] as const;

export function createReach<State extends string>(
  campaign: string,
  states: readonly State[],
  { minimum = 1 }: { minimum?: number } = {},
): Reach<State> {
  const counts = new Map<State, number>(states.map((state) => [state, 0]));
  let current = new Set<State>();
  let histories = 0;
  return {
    beginHistory() {
      current = new Set();
      histories += 1;
    },
    reach(state) {
      const count = counts.get(state);
      if (count === undefined) throw new Error(`${campaign}: undeclared reach state ${state}`);
      if (histories === 0) throw new Error(`${campaign}: reach(${state}) before beginHistory()`);
      if (current.has(state)) return;
      current.add(state);
      counts.set(state, count + 1);
    },
    recordHistory(entered) {
      this.beginHistory();
      for (const state of entered) {
        if (counts.has(state as State)) this.reach(state as State);
      }
    },
    counts: () => counts,
    assertReached() {
      const replaying = (process.env.MINNOW_SEED ?? "").trim() !== "";
      if (replaying || histories === 0) return;
      const missed = [...counts]
        .filter(([, count]) => count < minimum)
        .map(([state, count]) => `${state} (${String(count)})`);
      if (missed.length > 0) {
        throw new Error(
          `${campaign}: of ${String(histories)} generated histories, fewer than ` +
            `${String(minimum)} reached these states, so their laws were not enforced there: ` +
            missed.join(", "),
        );
      }
    },
  };
}

/**
 * The scaled-float codec at the safe-integer bounds (next/page/scaled-float.test.ts, review
 * B2-p2i-2 #3): a stored page whose base lies within 2^32 of +(2^53 − 1) or −(2^53 − 1), for each
 * delta width and each exponent band, read from the stored header (base sign, width byte, exponent
 * in aux), never inferred from the generator's inputs. Width 0 is the constant-integer case and
 * needs no bound of its own; every cell listed here is reachable: a page of n / 10^e for n within
 * the width's range of the bound, e in the band.
 */
export const SCALED_FLOAT_BOUNDARY_REACH = (["positive", "negative"] as const).flatMap((sign) =>
  ([1, 2, 4] as const).flatMap((width) =>
    (["exponent 0", "exponents 1-6", "exponents 7-15"] as const).map(
      (band) => `${sign} bound, width ${String(width)}, ${band}` as const,
    ),
  ),
);

/** Rebuild campaign: each source plus both successful and refused SQL must execute. */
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

/** Required boundary states for the integer arithmetic/aggregate campaign. */
export const INTEGER_EXACTNESS_STATES = ["positive overflow", "negative overflow", "safe"] as const;

export const INTEGER_MUTATION_EXACTNESS_STATES = [
  ...INTEGER_EXACTNESS_STATES,
  "integer trigger source",
  "float trigger source",
  "date-derived safe",
  "date-derived overflow",
  "sequence safe",
  "sequence overflow",
] as const;

export const INTEGER_ARITHMETIC_EXACTNESS_STATES = [
  ...INTEGER_EXACTNESS_STATES,
  "fractional parameter",
  "dictionary aggregate",
  "integer text safe",
  "integer text refusal",
  "fractional text refusal",
  "filtered raw aggregate",
] as const;

/** DOUBLE aggregates retain float arithmetic regardless of whole-valued contributions. */
export const DOUBLE_AGGREGATE_STATES = [
  "positive whole safe inputs",
  "negative whole safe inputs",
  "positive whole unsafe inputs",
  "negative whole unsafe inputs",
  "fractional inputs",
  "dictionary",
  "window",
  "unknown inputs",
  "filtered raw aggregate",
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
 * Pending requests resolved through the ledger after an owner death (next/testing/owner-election
 * .test.ts, review 3): a lost reply answered from the ledger, an absence proven, an effect left
 * unknown.
 */
export const LEDGER_RESOLUTION_STATES = [
  "commit replayed",
  "commit none",
  "inc replayed",
  "inc unknown",
] as const;

/**
 * A session's barrier after a reconnect (next/testing/owner-election.test.ts, B5-p2d review 1):
 * a fresh request refused while a loss stands, and run after a confirmed end discharged it.
 */
export const BARRIER_RESOLUTION_STATES = [
  "refused while lost",
  "ran after a confirmed end",
  "ran after an explicit ROLLBACK",
  "lost again after a confirmed end",
  "ran, never lost",
] as const;

/**
 * The storage kill campaign (browser-tests/next-storage.spec.ts, Gate A) on IndexedDB: kills must
 * land inside each kind of step's storage work: the worker had posted `began` and not `settled`,
 * and a platform request (an IndexedDB transaction created and not ended) was open (review B1-p2g
 * finding 2: `began` alone lands `window-<step>`, which reaches nothing).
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
 * The concurrent kill campaign on IndexedDB: a seeded delay arms a native-request gate; kills land with a platform
 * request open (a transaction created and not ended; the backend runs one at a time per
 * connection), of each kind, and while two or more operations are in their windows (review B1-p2g
 * finding 2: windows alone are reported, not counted).
 */
export const STORAGE_CONCURRENT_KILL_REACH = [
  "request-open",
  "publish-request-open",
  "log-request-open",
  "spill-request-open",
  "data-request-open",
  "request-open-with-two-operations-in-windows",
] as const;

/**
 * The concurrent workload under simulated power loss (spill/chaos-crash.test.ts): the crash must
 * land while several storage calls (session and spill calls that have run and not yet returned
 * their result, review B1-p2g finding 2) are issued, data and log calls among them.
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

/** Standalone load errors must already have an observer while planning is yielded. */
export const WINDOW_CANCEL_REJECTION_REACH = [
  "dictionary pending",
  "cancel while yielded",
  "rejection observed",
] as const;

/** Descriptor reuse across scan phases, endpoint page spans and residency changes. */
export const OUTPUT_CLASS_SCAN_REACH = [
  "bucket bounded scan",
  "exact bounded scan",
  "bounded padding",
] as const;

export const OUTPUT_BUCKET_POOL_REACH = [
  "held is never reused",
  "release after close",
  "neighbor size reused",
  "slack charged",
  "tight views only",
  "all charges released",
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

/** Each original write-differential seed retains all steps under all three task schedules. */
export const WRITE_DIFFERENTIAL_CLOCK_STATES = [
  "real clock",
  "every third check",
  "every seventh check",
] as const;

/**
 * SQL conformance (engine/sql-conformance.test.ts): the generator dimensions of the qualified
 * ORDER BY, correlated aggregate, EXISTS-over-aggregate and DISTINCT ON fixes. A state counts when
 * a case carrying it agreed with every oracle in a corpus run.
 */
const JOIN_KINDS = ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"] as const;
export const QUALIFIED_ORDER_STATES = [
  ...JOIN_KINDS.flatMap((kind) => [`${kind} ON`, `${kind} USING`]),
  ...JOIN_KINDS.filter((kind) => kind !== "FULL JOIN").flatMap((kind) => [
    `${kind} ON window`,
    `${kind} USING window`,
  ]),
  "single table",
  "derived FULL JOIN",
] as const;

export const CORRELATED_AGGREGATE_STATES = [
  "bound LIMIT 1",
  "bound LIMIT 0",
  "bound LIMIT 1 OFFSET 1",
  "bound OFFSET 0",
  "bound OFFSET 1",
  "bound ORDER BY 1 DESC LIMIT 1",
  "equality correlation",
  "range correlation",
  "select list",
  "where",
] as const;

export const EXISTS_AGGREGATE_STATES = [
  "exists COUNT(*)",
  "exists MAX(d.amount)",
  "exists unbounded",
  "exists LIMIT 0",
  "exists OFFSET 1",
  "where exists",
  "where not exists",
  "selected exists",
] as const;

export const DISTINCT_ON_STATES = [
  "ordinal key",
  "ordinal sort",
  "qualified expression key",
] as const;

/** A generated refusal campaign: both outcomes, compared against PostgreSQL. */
export const REFUSAL_STATES = ["refused", "accepted"] as const;

/** Outer locking target shapes compared with PostgreSQL in the read-only campaign. */
export const ROW_LOCK_TARGET_STATES = [
  "unused CTE",
  "constant derived",
  "CTE",
  "table derived",
  "OF constant",
  "OF table",
  "series",
  "empty table",
] as const;

/** A view remains a relation lock target even when its body has no table. */
export const ROW_LOCK_VIEW_STATES = ["read only refused", "read write allowed"] as const;

/** Real IndexedDB events count even when no per-request adapter promise is waiting for them. */
export const INDEXEDDB_NATIVE_PROGRESS_STATES = [
  "get",
  "getKey",
  "count",
  "cursor",
  "cursor continuation",
  "prevented request error",
  "transaction abort",
  "same connection",
  "other connection",
  "one waiter",
  "several waiters",
  "small budget",
  "large budget",
  "continuous native progress",
  "silence still bounded",
  "shared failure",
] as const;

/** Admission follows PG; the strength-free SELECT diagnostic never describes a syntax-only lock. */
export const ROW_LOCK_DIAGNOSTIC_STATES = [
  "read only refused",
  "read only allowed",
  "read write allowed",
  "early",
  "expanded view",
  "unlocked view",
  "retained cte",
  "nested",
  "point read",
  "weaker outer",
  "stronger outer",
  "cte boundary",
  "unused cte",
  "strongest KEY SHARE",
  "strongest SHARE",
  "strongest NO KEY UPDATE",
  "strongest UPDATE",
  "execute",
  "query",
  "typed",
  "cloned",
  "serialized",
  "cursor",
] as const;

/** Ordered transaction-mode coverage against PostgreSQL or the lossless lowering contract. */
export const TRANSACTION_MODE_ORDER_STATES = [
  "top level",
  "savepoint",
  "after query",
  "already read only",
  "begin read only",
  "begin read write",
  "execute",
  "compiled",
  "accepted",
  "refused",
  "duplicates",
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

/** PostgreSQL variable.c admission guards are per attribute and preserve idempotent isolation. */
export const TRANSACTION_ATTRIBUTE_STATES = [
  "begin modes",
  "set modes",
  "before query",
  "after query",
  "top level",
  "savepoint",
  "release",
  "rollback to",
  "same isolation",
  "changed isolation",
  "same deferrable",
  "changed deferrable",
  "same access",
  "changed access",
  "earlier write",
  "execute",
  "compiled",
  "accepted",
  "refused",
  "duplicate item",
  "mixed attributes",
  "isolation query refusal",
  "isolation savepoint refusal",
  "deferrable query refusal",
  "deferrable savepoint refusal",
] as const;

/**
 * RANGE offset frames over non-integer keys against PostgreSQL (next/testing/
 * lowering-pglite-review.test.ts, review B6-p2b-3 finding 1): exact NUMERIC around 2^53 and
 * with fractions, NUMERIC NaN / ±Infinity peers, float ±Infinity and NaN peers, and temporal
 * keys with interval offsets (refused, 0A000, until lowering takes them).
 */
export const RANGE_KEY_STATES = [
  "numeric exact",
  "numeric special",
  "float infinite",
  "float NaN",
  "temporal",
] as const;

/** Frame offset errors against PostgreSQL (review B6-p2b-3 finding 3). */
export const FRAME_OFFSET_STATES = [
  "accepted",
  "null offset",
  "negative offset",
  // A constant string takes the type its unit or key wants; an INTERVAL suits no numeric key.
  "string offset accepted",
  "interval offset refused",
  // Review B6-p2b-4: a minus sign on zero is zero; ROWS / GROUPS round decimals to bigint; a
  // decimal on an integer RANGE key is PostgreSQL's 0A000.
  "signed zero accepted",
  "rounded offset accepted",
  "numeric offset on an integer key",
  // Review B6-p2b-5: a ROWS / GROUPS offset past bigint (1e400) is 22003.
  "bigint out of range",
  // Review B6-p2b-6: the signed bigint range exactly: 2^63 - 1 runs, -2^63 is negative (22013).
  "bigint maximum accepted",
  "bigint minimum negative",
] as const;

/** HAVING names against PostgreSQL (review B6-p2b-3 finding 3). */
export const HAVING_NAME_STATES = [
  "accepted",
  "unknown column",
  "ungrouped column",
  "unknown table",
] as const;

/**
 * NULL keys in RANGE offset frames against PostgreSQL (next/testing/lowering-pglite-review.test.ts,
 * the B7 report): for a non-NULL current row, NULLs sort below every key (NULLS FIRST) or above
 * (NULLS LAST), so a frame that runs to that end includes them; a NULL row's frame is its NULL
 * peers.
 */
export const RANGE_NULL_STATES = [
  "nulls first in a frame",
  "nulls last in a frame",
  "nulls outside a frame",
  "null row",
] as const;

/** Exact NUMERIC window distances, including parser clones and expression identity. */
export const RANGE_DECIMAL_STATES = [
  "fractional distance",
  "2^53 distance",
  "2^63 distance",
  "direct frame",
  "CTE clone",
  "derived frame",
  "adjacent frame identity",
] as const;

/** Private frame metadata must survive the parser's plan-copy boundaries. */
export const FRAME_METADATA_STATES = [
  "exact ROWS",
  "exact GROUPS",
  "exact RANGE",
  "numeric RANGE refusal",
  "direct",
  "CTE",
  "derived",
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

/** Ordered transaction-mode coverage against PostgreSQL or the lossless lowering contract. */
export const TRANSACTION_MODE_ITEM_STATES = [
  "empty",
  "access",
  "isolation",
  "deferrable",
  "duplicates",
  "mixed kinds",
  "begin",
  "start",
  "set",
] as const;

/** Exact basic NUMERIC operations in the reference, checked as text against PostgreSQL. */
export const REFERENCE_DECIMAL_ARITH_STATES = [
  "add",
  "sub",
  "mul",
  "neg",
  "abs",
  "finite",
  "special",
  "zero",
  "large",
  "fractional",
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

/** Invalid bound-kind order differs from a legal same-kind frame with no members. */
export const WINDOW_FRAME_ORDER_REACH = [
  "shorthand",
  "ROWS",
  "RANGE",
  "GROUPS",
  "current then preceding",
  "following then current",
  "following then preceding",
  "allowed empty",
] as const;

/** M3 joins through actual storage/execution and both independent SQL engines. */
export const LOWER_M3_JOINS_REACH = [
  "keyless full",
  "key-only",
  "zero-column",
  "USING",
  "USING chain",
  "NATURAL",
  "inner",
  "left",
  "right",
  "full",
  "cross",
  "residual",
  "outer residual",
  "full residual",
  "null safe",
  "outer WHERE",
  "semi",
  "anti",
  "IN",
  "NOT IN",
  "correlated NOT IN",
  "mark",
  "EXISTS mark",
  "star",
  "uncorrelated EXISTS",
  "uncorrelated anti",
  "limited NOT IN",
  "OR EXISTS",
  "empty probe",
  "empty build",
  "NULL",
  "duplicates",
  "flushed",
  "reopened",
  "complete",
  "build column in expression",
  "aggregate over join",
  "probe-only projection",
  "nested join demand",
  "aggregate over nested joins",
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

/** next/testing/memory-pressure-pglite.test.ts: what ran short of memory. */
export const MEMORY_PRESSURE_SQL_REACH = [
  "concurrent joins spilled",
  "a join waited for admission",
  "wide join in memory",
  "wide join spilled",
  "12 or more 128-bit columns spilled",
  "128-bit columns beside other types spilled",
  "UPDATE ... FROM spilled its sources as the build side",
  "UPDATE ... FROM spilled its sources as the probe side",
  "DISTINCT without GROUP BY spilled",
  "row_number spilled",
  "rank spilled",
  "WITH TIES spilled",
] as const;

/** next/testing/open-memory.test.ts: opening a database at caps around the smallest that opens it. */
export const OPEN_MEMORY_REACH = [
  "opened",
  "refused below the owner's minimum",
  "refused for the opening's metadata",
] as const;

/** Join output demand over every expression shape and placement (join-demand-expressions). */
export const JOIN_DEMAND_EXPRESSION_REACH = [
  "searched CASE",
  "simple CASE",
  "CASE condition",
  "COALESCE",
  "NULLIF",
  "nested call",
  "IN list",
  "cast",
  "arithmetic",
  "nested shapes",
  "projection",
  "residual",
  "parent join key",
  "ORDER BY",
  "GROUP BY",
  "window argument",
  "PG exact",
] as const;

/** Primary-key LIMIT/OFFSET windows sized over only the groups they fetch. */
export const KEY_ORDER_WINDOW_REACH = [
  "work bound",
  "one group",
  "spans groups",
  "offset past end",
  "one-row limit",
  "over one batch",
  "descending",
  "deep offset",
  "PG exact",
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

/** SQL windows run through durable storage and the actual executor, not a plan interpreter. */
export const LOWER_M3_WINDOWS_REACH = [
  "literal window amounts",
  "duplicate window inputs",
  "min max",
  "integer average",
  "text order",
  "row_number",
  "rank",
  "running sum",
  "lag lead",
  "moving avg",
  "ranking",
  "value functions",
  "default peers",
  "whole partition",
  "different sorts",
  "named",
  "ROWS",
  "RANGE",
  "GROUPS",
  "empty",
  "singleton",
  "NULL peers",
  "flushed",
  "reopened",
  "complete",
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

/** Production Gate A executor bridge over real transfers and delayed cumulative credits. */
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

/** Production dictionary frames remain exact through stream deltas and real detachment. */
export const RESULT_DICTIONARY_REACH = {
  equality: "dictionary client equality and returned charges",
  codes: "stream dictionary codes and owned deltas",
  fallback: "stream dictionary cap fallback",
  loan: "dictionary delta progress loan repaid before finish",
  predecode: "dictionary wire form chosen before first frame",
  abandoned: "unpublished dictionary reservation returned on cancel",
} as const;

/** R8: a terminal result adopts authorized dedicated output, never a page or pooled slab. */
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

/** Worker-local graceful storage-campaign stop boundaries. */
export const STORAGE_STEP_DOWN_STATES = [
  "paused log lane",
  "admitted append",
  "go in transit",
] as const;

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

/** Discard-only benchmark receiver: columns end at consume, dictionaries at stream close. */
export const DISCARD_RECEIVER_REACH = [
  "disposed columns",
  "live dictionary",
  "sparse",
  "all valid",
  "empty frame",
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

export const EXPORT_RETURN_REACH = [
  "explicit frame return",
  "credit before frame return",
  "cancel while retained",
  "late return after cancel",
] as const;

export const OUTPUT_RETURN_PRESSURE_REACH = [
  "stale size replaced",
  "pressure close returns charges",
] as const;

export const OWNER_EXPORT_REACH = [
  "credit independent of return",
  "ordinary lifetime",
  "held after credit",
  "release after cancel",
  "early close",
  "release after reconnect",
  "release after owner change",
  "lost return does not block",
  "detached across reuse",
  "double release",
  "small frames",
  "large frames",
] as const;

export const OWNER_EXPORT_DATA_REACH = {
  real: ["real factory and SQL", "wide int64 and large text", "sparse source", "all-valid source"],
  dictionary: ["compacted dictionary delta", "later dictionary append"],
  views: ["first view partial", "later alias partial"],
  preconnect: ["close before connect", "cancel before connect", "concurrent next refused"],
} as const;

/** The owner cache exercises successful families, refusal fallbacks, binding and bounded retention. */
export const OWNER_PLAN_CACHE_STATES = [
  "integer template",
  "text template",
  "marker fallback",
  "transaction query",
  "bound write",
  "client parameters",
  "cache eviction",
] as const;

/** Owner plan retention is bounded by bytes, reclaimable, and LRU across all entry kinds. */
export const OWNER_PLAN_CACHE_POLICY_STATES = [
  "raw charged",
  "template charged",
  "marker charged",
  "oversized refused",
  "byte eviction",
  "governor reclaim",
  "close releases",
  "raw LRU",
  "template LRU",
  "mixed LRU",
] as const;

/** Private uncommitted-schema plans carry the same accounting and end with their transaction. */
export const OWNER_PRIVATE_PLAN_CACHE_STATES = [
  "private charged",
  "private rollback",
  "private commit",
  "private close",
] as const;

/** A read inside a writable transaction, decided beside its writer (writable-transaction-read-wait). */
export const WRITABLE_TRANSACTION_READ_REACH = [
  "served",
  "refused typed",
  "after a write in the transaction",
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

/** A statement's snapshot by its kind, behind each prefix (snapshot-statement-kind-pglite). */
export const SNAPSHOT_STATEMENT_KIND_REACH = [
  "syntax",
  "several",
  "control syntax",
  "analysis",
  "valid",
  "no snapshot",
  "empty",
  "behind a comment",
  "behind a carriage-return comment",
  "behind semicolons",
] as const;

/** The snapshot corpus (next/testing/snapshot-corpus-pglite.test.ts): each source of statements
 * and mutation, both engines' agreement either way, both divergence classes, and the
 * transaction control the probe skips. */
export const SNAPSHOT_CORPUS_REACH = [
  "original",
  "deleted tokens",
  "truncated",
  "duplicated token",
  "swapped keyword",
  "emptied list",
  "type modifier",
  "subquery form",
  "simulator statement",
  "next/ ran it",
  "next/ refused it",
  "both take it",
  "neither takes it",
  "syntax error taken",
  "several statements taken",
  "prepare: both take it",
  "prepare: neither takes it",
  "prepare: syntax error taken",
  "prepare: several statements taken",
  "transaction control, not probed",
] as const;

/** A read-only transaction's snapshot is taken by its first statement (read-only-snapshot-timing). */
export const READ_ONLY_SNAPSHOT_TIMING_REACH = [
  "commit before the snapshot seen",
  "commit after the snapshot unseen",
  "point read first",
  "refused write first",
  "read only after the first statement",
  "analysis error first",
  "syntax error first",
  "control syntax error first",
  "isolation fixed by a failed statement",
] as const;

/** Parameter values against their slots' input functions, the arithmetic they meet, and gaps in
 * parameter numbers (next/testing/parameter-codes-pglite.test.ts). */
export const PARAMETER_CODES_REACH = [
  "22P02",
  "22003 or other",
  "text accepted",
  "number accepted",
  "a bigint bound to a float slot",
  "NaN or Infinity bound to numeric",
  "a C space other than ' ' skipped",
  "a non-ASCII space refused",
  "a real two roundings get wrong",
  // #94 r2 review P3-2: checked against PGlite's answer for the positive text, negated.
  "a negative subnormal midpoint",
  "a 0x, 0o or 0b integer accepted",
  "underscores accepted",
  "an overflow before trailing junk",
  "a number bound to text",
  "a constant's input",
  "a constant refused",
  "real ⊕ real",
  "real ⊕ another numeric type",
  "a gap in the numbers",
  "no gap",
] as const;

/** A comparison of two typed columns, refused for a missing operator or compared (operator-sqlstate-pglite). */
export const OPERATOR_SQLSTATE_REACH = [
  "no operator",
  "compared",
  "multi-item list",
  "rows compared",
  "kept 42804",
  "untyped left",
  "untyped right",
  "executed",
  "untyped input refused",
  // #63 round 5: NOT around a predicate (the 0.x negation pass rewrites it; errors name the
  // operator as written).
  "negated",
  "negated refusal",
  // #63 round 6: next/'s front-end passes beneath NOT (upper-case names folded, USING and
  // NATURAL joins merged).
  "upper-case names",
  "using join",
  "natural join",
  "merged column compared",
] as const;

/** Index runs over wide keys (next/testing/wide-index-keys-generated.test.ts): a flush and a
 * merge split a run whose fences pass the blob cap, and the pieces survive a reopen and audit. */
export const WIDE_INDEX_KEYS_REACH = [
  "flush split",
  "merge split",
  "merged",
  "keys past 2 KiB",
  "popular keys",
  "deleted",
  "updated",
  "reopened and audited",
  "index built over rows",
] as const;

/** PG per-attribute mode transitions, statement attempts, savepoints and transaction cleanup. */
export const OWNER_TRANSACTION_MODE_STATES = [
  "read-only begin",
  "read-write begin",
  "read-only refusal",
  "mode refusal",
  "query work",
  "modify work",
  "ddl work",
  "show work",
  "constant snapshot",
  "scan snapshot",
  "point snapshot",
  "set read-only",
  "set read-write",
  "isolation metadata",
  "deferrable",
  "not deferrable",
  "commit reset",
  "rollback reset",
  "rollback modes",
  "release modes",
  "last read-only wins",
  "last read-write wins",
  "write prefix retained",
  "rollback snapshot boundary",
  "failed write snapshot",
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

/** Effective lock admission after expansion, including cached and synchronous owner paths. */
export const OWNER_ROW_LOCK_STATES = [
  "direct",
  "point",
  "empty",
  "nested",
  "nested-body",
  "view",
  "view-body",
  "cte-body",
  "cte-reference",
  "unused-cte",
  "cte-graph-one",
  "cte-graph-two",
  "recursive-base",
  "recursive-step",
  "constants",
  "cold locking refusal",
  "cached locking refusal",
  "normal point refusal",
  "synchronous point refusal",
  "UPDATE",
  "NO KEY UPDATE",
  "SHARE",
  "KEY SHARE",
] as const;
export const OWNER_MODE_ORDER_STATES = [
  "BEGIN",
  "START TRANSACTION",
  "SET TRANSACTION",
  "readOnly then readWrite",
  "readWrite then readOnly",
  "root SET",
  "one savepoint SET",
  "nested savepoint SET",
  "read-only SET entry",
  "read-write SET entry",
  "readOnly then readWrite under writable savepoint",
  "readWrite then readOnly under writable savepoint",
  "readOnly then readWrite under read-only savepoint",
  "readWrite then readOnly under read-only savepoint",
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

/** Native R25 list pages are decoded from paid slab views, without per-extent objects. */
export const NATIVE_EXTENT_LIST_REACH = [
  "shared prepaid page windows",
  "shared page descriptor validation",
  "full safe integer offsets",
  "coalesced page reads",
  "synchronous scalar pairs",
] as const;

/** R8's queue grows on disk and frees bounded batches without publication-time admission. */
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

export const FLUSH_ROLLBACK_REACH = [
  "flush held before publication",
  "rollback removes the new tail",
  "later committed row survives publication and reopen",
] as const;

/** testing/stopped-caller-gates.test.ts (#84 round 3): a native statement cancelled at each owner
 * gate, with and without an earlier listener that stops the abort event. */
/** next/testing/published-read-signals.test.ts (#84 round 3 review). */
export const PUBLISHED_READ_SIGNALS_REACH = [
  "reader borrow",
  "reader wait",
  "reader fail",
  "stopped caller listener",
  "cleanup in the caller's listener",
  "memoized read",
  "primitive reason",
] as const;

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
  // #84 round 3 review: the command execution's, prefix images' and child inputs' gates, the
  // statement's own signal aborted after a gate and before the commit, and an abort that lands
  // while the gate's call still waits.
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
  // #84 round 4 review: an abort while the client captures the statement's parameters.
  "cancelled at parameter capture",
] as const;

// #84 round 5 review, P1: requests across the first welcome keep issue order, and a call
// cancelled before its request was sent ends with no effect.
export const PRE_WELCOME_ORDER_REACH = [
  "issued before connect",
  "issued during hello",
  "issued before drain",
  "issued connected",
  "cancelled before connect",
  "cancelled during hello",
  "cancelled before drain",
  "transaction cancelled before welcome",
  "stopped propagation",
  "writes on either side of hello",
  // #84 round 6 review, P1: the queue's one sender, across a reconnect too.
  "issued while an earlier request is copied",
  "transaction committed",
  "transaction across a reconnect",
  "on the first connection",
  "on a reconnect",
  "on a replace",
  "a connection replaced before its drain",
] as const;

export const ROOT_CREDIT_REACH = [
  "five overlapping root frames prepaid",
  "large frame credit and encoded compatibility",
  "refusal keeps owned roots and charge intact",
  "independent descriptor accounting",
  "late snapshot release refunds its owner",
] as const;

export const STORAGE_SERIAL_INDEX_REACH = [
  "bounded native index page",
  "multiple index pages",
  "exact tiny-record image",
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

/** Each original crash-sweep seed must finish every backend/placement combination. */
export const SPACE_CRASH_SWEEP_REACH = [
  "files/growing",
  "files/relocating",
  "IndexedDB/growing",
  "IndexedDB/relocating",
] as const;

/** Page-close expectations include every ack, even when recovery precedes several publishes. */
export const STORAGE_PAGE_BOUNDARY_REACH = [
  "waits for the armed acknowledgement",
  "next intent held",
  "one root since recovery",
  "two roots since recovery",
] as const;

/** B4's publication-stable memory provider, independently bounded before value I/O. */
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

/** Catalogue order checks preserve peers but reject reordered distinct key groups. */
export const CATALOGUE_ORDER_REACH = [
  "ascending",
  "descending",
  "multiple keys",
  "ordinal",
  "null keys",
  "ties",
  "window order only",
] as const;

/** Ordered-set SQL is checked against independent PostgreSQL and shipped-engine outcomes. */
export const ORDERED_SET_REACH = [
  "percentile_cont",
  "percentile_disc",
  "mode",
  "mode tie",
  "interpolation",
  "integer",
  "double precision",
  "numeric(12,2)",
  "bigint",
  "grouped",
  "scalar",
  "ascending",
  "descending",
  "empty input",
  "null values",
  "null group",
  "null fraction",
  "zero fraction",
  "one fraction",
  "range error",
] as const;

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

/** Unary numeric spelling must be typed before overload resolution, arithmetic after it. */
export const SIGNED_LITERAL_REACH = [
  "cached int4",
  "cached int8",
  "unlifted expression",
  "cached int4 minimum",
  "cached int8 minimum",
  "bare",
  "parenthesized",
  "multiply",
  "subtract",
  "double sign",
  "cast",
  "integer spelling",
  "decimal spelling",
  "int4 boundary",
  "int8 boundary",
  "ROUND rows",
  "overload refusal",
] as const;

/** DATE constants preserve the complete finite range and sentinel values before execution. */
export const DATE_LITERAL_REACH = [
  "finite",
  "BC parser",
  "maximum parser",
  "before epoch",
  "at or after epoch",
  "minimum",
  "maximum",
  "leap day",
  "infinity",
  "-infinity",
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

/** SQL literals retain source fractions before the legacy Date boundary, in every scope. */
export const TIMESTAMP_LITERAL_REACH = [
  "fraction 0",
  "fraction 1",
  "fraction 2",
  "fraction 3",
  "fraction 4",
  "fraction 5",
  "fraction 6",
  "direct",
  "derived",
  "CTE",
  "view",
  "grouped literals",
  "aggregated literals",
  "default SQL",
  "before PG epoch",
  "at or after PG epoch",
  "sub-millisecond",
  "trailing fraction zeros",
  "positive day difference",
  "negative day difference",
  "microsecond comparison",
  "leap day",
  "day carry",
  "wide timestamp",
  "ignored nonzero literal zone",
  "UTC or absent literal zone",
] as const;

/** Typemod admission must not silently turn native microseconds into an unrounded timestamp(p). */
export const TIMESTAMP_PRECISION_REACH = [
  "precision 0",
  "precision 1",
  "precision 2",
  "precision 3",
  "precision 4",
  "precision 5",
  "precision 6",
  "precision 7",
  "target 0",
  "target 1",
  "target 2",
  "target 3",
  "cast",
  "column",
  "rounding refused",
  "full precision executes",
  "full precision column",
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

/** Literal JSON_TABLE desugaring keeps row order, multiplicity, NULLs and text exact. */
export const JSON_TABLE_VALUES_REACH = [
  "empty",
  "one row",
  "multiple rows",
  "NULL text",
  "NULL integer",
  "duplicates",
  "escaped text",
  "negative integer",
] as const;

/** JSON_TABLE NULL values carry declarations before UNION ALL resolves unknown constants. */
export const JSON_TABLE_NULL_REACH = [
  "smallint",
  "integer",
  "bigint",
  "real",
  "double precision",
  "boolean",
  "text",
  "numeric",
  "date",
  "timestamp without time zone",
  "timestamp with time zone",
  "empty",
  "single NULL",
  "NULL-only prefix",
] as const;

/** Native groups acquire one complete minimum; moving its ordinary credit never re-admits. */
export const NATIVE_CREDIT_STATES = [
  "private progress group",
  "transfer keeps queued admission waiting",
  "named native split",
  "same owner transfer",
  "live allocation protected",
  "loan credit protected",
  "foreign owner refused",
  "closed side refused",
  "close returns exact holdings",
  "queued group holds nothing",
  "zero group takes no credit",
  "queued cancellation",
  "queued request snapshot",
  "invalid credit rejected",
  "invalid group rejected",
  "served cancellation",
] as const;

/** Required in the B1 integration, whose cache can take allocated native credit. */
export const NATIVE_CREDIT_CACHE_STATES = [
  "takeover owns real buffer",
  "transfer after takeover",
  "close leaves retained owner paid",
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

/** B3: low-cap commit encoding owns a bounded, independently counted set of actual buffers. */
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

/** B3: physical power loss at multipart prefixes and the complete but unacknowledged body. */
export const WRITE_STREAM_CRASH_STATES = [
  "strict",
  "relaxed",
  "prefix",
  "complete",
  "retry and reopen",
] as const;

/** B3: bounded canonical row-id ordering of a large deletion body. */
export const WRITE_DELETE_STREAM_STATES = [
  "reverse",
  "zigzag",
  "charged order loan",
  "bounded rank walk",
  "empty after reopen",
] as const;

/** B3: the bounded byte sink preserves all supported frame-column representations. */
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

/** B3: string metadata uses owned UTF-8 storage or bounded streaming before stringification. */
export const WRITE_REQUEST_BUFFER_STATES = [
  "streamed metadata",
  "single-buffer metadata",
  "sequence UTF-8",
  "no unowned string buffer",
] as const;

/** B3/B5: async sequence callers stop at cancellation before continuing batched inputs. */
export const OWNER_SEQUENCE_PRESSURE_STATES = [
  "plain sequence expression",
  "case then sequence expression",
  "case else sequence expression",
  "last value",
  "remaining values",
  "no later sequence call",
  "statement rolled back",
] as const;

/** B3: one oversized input call admits bounded pieces without changing statement atomicity. */
export const WRITE_BATCH_ADMISSION_STATES = [
  "memory",
  "indexeddb",
  "startup retained",
  "other live working memory",
  "oversized input",
  "staged within call",
  "durable reopen",
] as const;

/** B3 review: transient reader memory must delay metadata publication, never poison it. */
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

/** R23.5 / key-index chain ordering: a popular non-unique key can fill the whole memtable. */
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

/** R23/R5 cursor state is bounded by run count; shared cold indexes are separately governed. */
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

/** An open cursor must not root cache-owned arrays or encoded bytes after eviction. */
export const WRITE_RANGE_NAVIGATION_LIFETIME_STATES = [
  "desc",
  "bounded asc",
  "bounded desc",
  "1024 keys",
  "16384 keys",
  "131072 keys",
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

/** PG-valid guide-9 SQL must retain text extraction and distinguish absent/JSON-null paths. */
export const GUIDE9_JSON_CAST_REACH = [
  "integer",
  "negative",
  "string",
  "escaped string",
  "boolean",
  "JSON null",
  "missing member",
  "missing parent",
  "null parent",
  "explicit JSON",
  "text result",
  "original ambiguity",
  "native execution",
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

/** Prevalidated worklists stay under R8 with roots held, avoiding a second root scan. */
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

/** EXCEPT counts equality classes (including NULL), unlike strict join equality. */
export const EXCEPT_SQL_REACH = [
  "nested",
  "binary",
  "ALL",
  "DISTINCT",
  "empty left",
  "empty right",
  "empty result",
  "NULL keys",
  "escaped Unicode",
  "left duplicates",
  "right duplicates",
  "bag output",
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

export const EXCEPT_SPILL_REACH = [
  "oversized page",
  "scratch backend",
  "memory backend",
  "collision fallback",
  "spill",
  "resident",
  "ALL",
  "DISTINCT",
  "dictionary",
  "flat",
  "NULL keys",
  "unequal batches",
  "exact PG",
  "cleanup",
  "left duplicates",
  "right exceeds left",
  "tight oversized pressure",
] as const;

/** Canonical equality cannot discard the chosen left tuple's presentation. */
export const EXCEPT_REPRESENTATIVE_REACH = [
  "wide integer",
  "interval fields",
  "decimal scale",
  "negative zero",
  "ALL",
  "DISTINCT",
  "spill",
  "collision",
  "cleanup",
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

export const EXACT_STEP_REACH = [
  "active",
  "queued",
  "cancelled",
  "drained",
  "default",
  "private",
] as const;

export const EXACT_PACE_REACH = ["timer", "cancelled", "completed", "released"] as const;

export const EXACT_FAST_REACH = [
  "private window",
  "private fallback",
  "private exact",
  "ordinary window",
  "ordinary fallback",
  "ordinary exact",
  "released",
] as const;

/** Both exact-read implementations run every existing seed/history count. */
export const EXACT_READER_REACH = { storage: "storage reader", memory: "memory reader" } as const;

/** JSON extraction keeps lexical values and the last matching field, including escaped names. */
export const JSON_EXTRACTION_REACH = [
  "array Unicode",
  "nested raw output",
  "decoded text",
  "raw JSON",
  "direct",
  "derived",
  "CTE",
  "NULL selector",
  "negative index",
  "exact number text",
  "duplicate escaped key",
  "JSON null",
  "missing field",
  "Unicode error",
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

/** Runtime text casts must validate syntax, including unselected spelling features. */
export const JSON_VALIDATION_REACH = [
  "array comma",
  "object comma",
  "leading zero",
  "exponent",
  "escape",
  "valid decimal",
] as const;

/** The front end normalizes these values before lowering; do not credit an inexact execution. */
export const JSON_MATERIALIZED_REACH = [
  "direct",
  "CTE",
  "typed refusal",
  "negative",
  "scale preserved by PG",
] as const;

/** Every JSON navigation phase consumes the same worker task budget, even zero-length tokens. */
export const JSON_SCAN_BUDGET_REACH = [
  "closing stack",
  "empty-string negative index",
  "empty-string positive index",
  "shared clock",
] as const;

/** Narrow lexical normalization witness against the shipped engine and two PG queries. */
export const JSON_CURRENT_LEXICAL_REACH = [
  "zero",
  "negative",
  "positive",
  "exact PG result",
  "canonical PG witness",
  "wrong value rejected",
] as const;

/** Wide JSON projections resume the suspended column instead of replaying completed columns. */
export const JSON_PROJECTION_REACH = [
  "one column",
  "many columns",
  "64 columns",
  "linear evaluation",
  "returned charges",
] as const;

/** PG admits text/int4 selectors (including int2 widening), not boolean/numeric/int8. */
export const JSON_KEY_TYPES_REACH = [
  "boolean",
  "fractional",
  "numeric integral",
  "int8",
  "int2 widening",
  "text",
  "42883",
  "text extraction",
  "raw extraction",
] as const;

/** Text projections cannot hide a parameter document from source-envelope admission. */
export const JSON_PARAMETER_ENVELOPE_REACH = [
  "direct",
  "derived text",
  "CTE text",
  "VALUES text",
  "SQL NULL",
  "decimal spelling",
  "computed document",
] as const;

/** Literal JSON can be larger than the default result-progress allowance in UTF-8. */
export const JSON_LITERAL_PROGRESS_REACH = [
  "one output",
  "many outputs",
  "literal only",
  "stored source plus literal",
  "UTF8 over private default",
  "competing pressure",
  "returned all grants",
] as const;

/** Calendar operators keep the interval's fields and clamp months before adding days/time. */
export const CALENDAR_SQL_REACH = [
  "timestamp",
  "date",
  "timestamptz",
  "direct",
  "derived",
  "CTE",
  "view",
  "add",
  "subtract",
  "NULL",
  "month end",
  "sub-millisecond",
  "negative field",
] as const;

/** INTERVAL EXTRACT keeps PostgreSQL field definitions, numeric scales and error admission. */
export const INTERVAL_EXTRACT_SQL_REACH = [
  "week",
  "negative quarter",
  "epoch",
  "year",
  "month",
  "day",
  "hour",
  "minute",
  "second",
  "milliseconds",
  "microseconds",
  "decade",
  "century",
  "millennium",
  "quarter",
  "unsupported field",
  "unknown field",
  "NULL",
  "negative fields",
  "microsecond scale",
  "large exact coefficient",
  "direct",
  "derived",
  "CTE",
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

/** SRF arity/type resolution, strict NULL arguments and overflow-safe integer termination. */
export const SERIES_SQL_REACH = [
  "direct",
  "derived",
  "CTE",
  "empty",
  "NULL argument",
  "int4",
  "int8",
  "int2 widening",
  "timestamp",
  "microsecond step",
  "calendar step",
  "last integer overflow stops",
  "ambiguous overload",
  "zero step",
] as const;
/** Native series has no inherited materialization cap and obeys consumer demand. */
export const SERIES_LARGE_REACH = [
  "past shipped row cap",
  "LIMIT stops huge range",
  "LIMIT 0 skips zero step",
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

/** Joins of repeated keys over several output batches (next/testing/join-output-columns). */
export const JOIN_OUTPUT_REACH = [
  "JOIN",
  "LEFT JOIN",
  "RIGHT JOIN",
  "FULL JOIN",
  "left columns",
  "right columns",
  "both sides",
  "no columns",
  "stored",
  "recent",
] as const;

/** Aggregates over joins of every ordered pair of payload columns: what else the join has. */
export const JOIN_AGGREGATE_REACH = [
  "JOIN",
  "LEFT JOIN",
  "RIGHT JOIN",
  "FULL JOIN",
  "key INTEGER",
  "key DOUBLE PRECISION",
  "key TEXT",
  "two columns",
  "three columns",
  "both sides",
  "with NULLs",
  "without NULLs",
  "stored",
  "recent",
] as const;

/** UNION ALL includes all seed duplicates and NULL values until the step predicate empties. */
export const RECURSIVE_SQL_REACH = [
  "limited demand",
  "filtered step",
  "later selected slot",
  "base only",
  "step rows",
  "empty base",
  "NULL seed",
  "duplicate seed",
  "multiple seeds",
  "negative step",
  "zero value step",
  "exact PG",
] as const;
/** Work-table spill preserves input order, hence the promised float8 accumulation order. */
export const RECURSIVE_SPILL_REACH = [
  "competing pressure",
  "FIFO exact rows",
  "ordered PG SUM",
  "spill",
  "scratch service",
  "memory service",
  "small cap",
  "returned all bytes",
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
/** Every shape of a recursive term, over every shape of graph, state of table and kind of UNION. */
export const RECURSIVE_JOIN_REACH = [
  "tree",
  "forest",
  "acyclic",
  "cyclic",
  "stored",
  "recent",
  "stored and recent",
  "indexed",
  "no index",
  "work rows first",
  "table first",
  "comma join",
  "primary key",
  "left join",
  "right join",
  "two tables",
  "tables joined first",
  "table and left join",
  "EXISTS",
  "NOT EXISTS",
  "IN",
  "NOT IN",
  "computed key",
  "non-equality",
  "text key",
  "subquery",
  "CTE",
  "scalar subquery",
  "correlated count",
  "UNION ALL",
  "UNION with depth",
  "UNION to the end",
  "id columns",
  "path columns",
  "amount columns",
  "last columns",
  "all columns",
  "index lookup",
  "lookups, then the whole table",
  "recursive rows",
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

/** Adjacent parser intervals remain separate across CSE and cloned query scopes. */
export const CALENDAR_IDENTITY_REACH = [
  "aggregate",
  "grouped",
  "direct",
  "derived",
  "CTE",
  "view",
  "wide",
  "small",
  "adjacent exact",
] as const;
/** R17.1 output rendering depends on explicit bigint operands, not an implicit widening. */
export const SERIES_RENDER_REACH = [
  "explicit bigint",
  "implicit int8",
  "derived",
  "direct",
  "PG exact",
] as const;
/** Function identity affects SQL return types and overload selection, including through clones/CSE. */
export const DATE_PART_SQL_REACH = [
  "interval",
  "date",
  "timestamp",
  "timestamptz",
  "direct",
  "derived",
  "CTE",
  "view",
  "aggregate identity",
  "NULL",
  "PG result types",
  "exact interval value",
  "date/time exact value",
  "float ROUND refused",
  "numeric ROUND executes",
  "float cancellation",
  "epoch",
  "second",
  "milliseconds",
  "microseconds",
  "year",
  "month",
  "day",
  "quarter",
  "week",
] as const;

/** Coverage-sized SQL histories retain every original phase/pressure state. */
export const AGG_HANDOFF_SQL_REACH = [
  "headroom released at scan open",
  "growth boundary pressure",
  "followers start at first handoff",
  "several executions",
  "scalar",
  "grouped",
  "skewed dominant group",
  "many small groups",
  "filtered transitions",
  "pressure checkpoint",
  "restore admission",
  "temporary pinned holder",
  "holder releases",
  "cancel pending phase",
  "cancel restore pass",
  "snapshot retained",
  "owned parameter",
  "empty owned parameter",
  "resident follower",
  "empty filtered resident state",
  "PG exact",
  "scratch service",
  "zero",
  "bounded 8192-row source",
  "owned parameter at most 8KiB",
  "1024 small groups retained",
  "stable restore entered",
] as const;

/** Aggregation waits before retaining state, then grows solely inside its admitted workspace. */
export const AGGREGATE_PROGRESS_REACH = [
  "stored dictionary certificate",
  "bounded memory certificate",
  "temporary pinned holder waits",
  "cancelled credit wait",
  "competing holder releases",
  "no shared growth headroom",
  "private resize",
  "codebook translation growth",
  "tuple growth",
  "PG exact bits",
  "concurrent prepared executions",
  "all credit returned",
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

/** Scratch ownership/free metadata is paged, including direct appends and close descriptors. */
export const SCRATCH_METADATA_REACH = [
  "interleaved direct appends",
  "metadata pressure fallback",
  "round trip",
  "fragmented reuse",
  "close returns charge",
  "bounded release descriptors",
  "metadata pages reused",
  "release failure and sweep retry",
  "metadata corruption refusal",
  "nonadjacent frees beyond a metadata page",
  "metadata namespace isolation",
  "allocator fence",
  "unsettled native metadata retains charge",
  "metadata pages kept in memory",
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

/** Concurrent wide sorts never retain one step loan while requesting another. */
export const SORT_PROGRESS_PRESSURE_REACH = [
  "five wide columns",
  "normal room exhausted",
  "single owner loan",
  "exact PG output",
  "two sorts fit alone",
  "queued sort has no loan",
  "with ties boundary row",
  "peer rows across runs",
  "both complete",
  "queued WITH TIES completes",
  "cancel waiting sort",
  "later admitted sort",
  "zero resources",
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

/** JSONB canonical bytes preserve SQL NUMERIC scale, decoded key order and last duplicates. */
export const JSONB_SQL_REACH = [
  "profile bytes",
  "EXCEPT below JSON",
  "stored TEXT",
  "EXCEPT left",
  "EXCEPT right",
  "derived",
  "CTE",
  "view",
  "direct",
  "key order",
  "exact number",
  "last duplicate",
  "Unicode",
  "array",
  "negative index",
  "number expansion",
  "JSON null",
  "scalar",
  "missing or mismatch",
] as const;

/** JSON retry owns files/parameters but no live producer grant while a native group queues. */
export const JSONB_PRESSURE_REACH = [
  "large parameter fragments",
  "owned parameters",
  "complete producer retirement",
  "FIFO wait",
  "spill checkpoint",
  "unary",
  "EXCEPT right",
  "queued cancellation",
  "recovery",
  "resume",
  "returned files and grants",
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

/** Fragmented JSON checkpoints restore a single admitted row under independent pressure. */
export const JSONB_WIDE_REACH = [
  "multi-byte UTF8",
  "observed byte progress",
  "observed fragment progress",
  "UTF8 fan-out megabyte",
  "multiple payload fragments",
  "large parameter at cap",
  "stored source",
  "zero source",
  "one output",
  "five outputs",
  "UTF8 megabyte",
  "competing pressure",
  "returned files and grants",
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

/** LIMIT/filter demand survives JSON growth without eagerly surfacing later row errors. */
export const JSONB_DEMAND_REACH = [
  "nested JSON error",
  "nested data error",
  "producer filter error",
  "limit 0",
  "limit 1",
  "limit 2",
  "project",
  "filter",
  "producer error",
  "growth before demand satisfied",
  "early error",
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

/** PostgreSQL JSONB error precedence across independently defective input fragments. */
export const JSONB_ERROR_ORDER_REACH = [
  "array",
  "object",
  "nested",
  "defective keys",
  "two defects",
  "three or more defects",
  "token lookahead",
  "malformed numeric token",
  "same string defects",
  "Unicode before lexical",
  "numeric before lexical",
  "lexical before Unicode",
  "SQLSTATE 22P02",
  "SQLSTATE 22P05",
  "SQLSTATE 22003",
] as const;

/** Only native byte/fragment/result advancement keeps the JSONB pressure deadline alive. */
export const JSONB_WIDE_DEADLINE_REACH = [
  "productive work",
  "past old total deadline",
  "stalled work cancelled",
  "returned timer owners",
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

export const WINDOW_TOPK_SQL_REACH = [
  "rank",
  "row_number",
  "aliases",
  "unbounded control",
  "ordered PG rows",
  "empty",
  "rank frame canonicalization",
  "computed guard",
  "multiple functions",
  "shared consumer",
  "reverse comparison",
  "strict bound",
  "dense_rank",
  "equality bound",
  "reverse equality bound",
  "parameterized equality bound",
  "non-positive equality guard",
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

export const SQL_ALIAS_ISOLATION_REACH = [
  "text alias mutation",
  "integer alias mutation",
  "structured transfer",
  "nullable aliases",
  "all resources returned",
] as const;
export const FRAME_PACING_REACH = [
  "flat aliases",
  "dictionary aliases",
  "wide arrays counted once",
  "distinct backing",
  "transferred payload",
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

/** SQL producer cuts must pass through the shared retaining-parent controller. */
export const RETAINING_CONSUMER_REACH = [
  "join",
  "window",
  "build",
  "probe",
  "JSON cut",
  "native checkpoint",
  "PG exact",
  "kind INNER",
  "kind LEFT",
  "kind RIGHT",
  "kind FULL",
  "kind CROSS",
  "kind semi",
  "kind anti",
  "kind mark",
  "descendant excluded",
  "actual build",
  "actual probe",
] as const;

/** Observe both producer kinds reaching the SAME retaining-parent admission path. */
export const RETAINING_AGGREGATE_REACH = [
  "join",
  "window",
  "build",
  "probe",
  "aggregate cut",
  "JSON cut",
  "mixed producers",
  "observed spill",
  "shared idle account",
  "PG exact",
  "zero grants/files",
  "kind INNER",
  "kind LEFT",
  "kind RIGHT",
  "kind FULL",
  "kind CROSS",
  "kind semi",
  "kind anti",
  "kind mark",
  "EXCEPT left retained",
  "actual build",
  "actual probe",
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

/** A native retaining parent must preserve demand and saved terminal error position. */
export const RETAINING_ERROR_REACH = [
  "zero demand",
  "valid prefix",
  "terminal error",
  "state 22P02",
  "state 22003",
  "state 22P05",
  "limit 0",
  "limit 1",
  "limit 5",
  "limit 6",
  "streaming projection",
  "eager barrier",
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

export const RETAINING_WINDOW_ROUTE_REACH = [
  "JSON producer",
  "hybrid producer",
  "row_number",
  "rank",
  "sum",
  "lag",
  "avg",
  "bounded rank",
  "bounded row_number",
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

export const RETAINING_TOPK_SQL_CUT_REACH = [
  "hybrid",
  "JSONB",
  "rank",
  "row_number",
  "empty cut",
  "nonempty cut",
  "two cuts",
  "bounded after restore",
  "exact PostgreSQL",
  "zero resources",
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

/** Query-root ownership histories include pressure and cancellation, not only steady hits. */
export const QUERY_ROOT_OWNERSHIP_REACH = [
  "exact borrower charge",
  "optional memo refusal keeps complete root",
  "full reference isolation",
  "active pin survives eviction",
  "idle eviction reparses safely",
  "pending cancellation drains",
  "zero owner charges",
] as const;

/** Heterogeneous constructor output is compared byte-for-byte, never parsed/reordered. */
export const JSON_CONSTRUCT_REACH = [
  "json_build_object",
  "json_object",
  "json_build_array",
  "json_array",
  "duplicate keys",
  "NULL handling",
  "int8 precision and numeric scale",
  "nested typed JSON",
  "UTF8",
  "escapes",
  "exact text",
] as const;

export const JSON_CONSTRUCT_PRESSURE_REACH = [
  "observed admission wait",
  "cancel waiting admission",
  "resume waiting admission",
  "growth handoff",
  "unary ancestor",
  "EXCEPT ancestor",
  "exact text",
  "zero resources",
] as const;

export const JSON_CONSTRUCT_NUMERIC_REACH = [
  "wide coefficient",
  "maximum integer digits",
  "maximum scale",
  "positive",
  "negative",
  "exact text",
] as const;

export const JSON_CONSTRUCT_CAP_REACH = [
  "JSONB streaming canonicalization",
  "JSON construction",
  "largest fit",
  "above result window floor",
  "small result window",
  "first cannot fit",
  "result buffer identity",
  "two copies",
  "exact PostgreSQL",
  "zero resources",
] as const;

export const JSON_CONSTRUCT_NESTED_REACH = [
  "JSON",
  "JSONB",
  "deep dependencies",
  "multi-fragment control expansion",
  "projected sibling pins",
  "exact PostgreSQL",
  "zero resources",
] as const;

export const JSON_CONSTRUCT_HISTORY_REACH = [
  "afterEach restoration",
  "abandoned shrinker stopped",
  "queued execution cancelled",
  "late closer inert",
  "idempotent close",
  "zero resources",
] as const;

export const JSON_RESULT_OWNERSHIP_REACH = [
  "live result charge",
  "delivery fence",
  "one column",
  "two columns",
  "generated read cut",
  "cancel while read",
  "read fault",
  "zero resources",
] as const;

export const JSON_RESULT_CONCURRENT_REACH = [
  "two queries one governor",
  "queued native admission",
  "held opposite credit",
  "cancel queued follower",
  "resume queued follower",
  "concurrent delivery",
  "cancel concurrent delivery",
  "exact PostgreSQL",
  "zero resources",
] as const;

export const JSON_EXCEPT_RESULT_BOUND_REACH = [
  "JSON",
  "JSONB",
  "larger retained left",
  "exact PostgreSQL",
  "zero spill",
] as const;

export const JSON_CONSTRUCT_ARITY_REACH = [
  "JSON",
  "JSONB",
  "at boundary",
  "above boundary",
  "exact PostgreSQL",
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

export const JSON_RESULT_MIXED_REACH = [
  "wide JS coefficient copy",
  "compact coefficient copy",
  "JSON",
  "JSONB",
  "fits whole cap",
  "exact PostgreSQL",
  "zero resources",
] as const;

export const JSONB_CONSTRUCT_ERROR_REACH = [
  "Unicode before NULL key",
  "numeric before NULL key",
  "NULL key before Unicode",
  "typed key before value",
  "surrogate conversion",
  "three or more defects",
  "exact PostgreSQL SQLSTATE",
  "zero spill",
] as const;

export const JSONB_ALLOCATION_FAULT_REACH = [
  "allocator arena",
  "allocator pool",
  "allocator grant",
  "early constructor",
  "middle constructor",
  "late constructor",
  "original failure cause",
  "zero files/grants before close",
] as const;

export const JSON_FLOAT_REACH = [
  "decimal tie rounds down to even",
  "decimal tie rounds up to even",
  "float4 bits",
  "float8 bits",
  "near 2^24",
  "near 2^53",
  "rounding ties and neighbours",
  "float4 midpoint exclusion",
  "float8 midpoint exclusion",
  "float4 subnormal",
  "float8 subnormal",
  "negative zero",
  "positive zero",
  "special values",
  "exponent transitions",
  "scalar JSON and JSONB",
  "array constructors",
  "scalar keys",
  "exact PostgreSQL text",
] as const;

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

export const NUMERIC_FIXED_SQL_REACH = [
  "small",
  "int64 fit",
  "positive overflow",
  "negative overflow",
  "cancelling overflow",
  "grouped",
  "scalar",
  "selection",
  "flushed scan",
  "multi-batch",
  "PGlite exact",
  "zero resources",
] as const;

export const INTEGER_AVG_WINDOW_FRAMES = [
  "whole partition",
  "running ROWS",
  "running RANGE",
  "moving ROWS",
  "moving RANGE",
  "moving GROUPS",
] as const;

/** Integer AVG uses NUMERIC division over an exact sum and non-NULL count. */
export const INTEGER_AVG_REACH = [
  ...(["smallint", "integer", "bigint"] as const).flatMap((type) => [
    `grouped ${type}` as const,
    ...(["resident", "streamed"] as const).flatMap((route) =>
      INTEGER_AVG_WINDOW_FRAMES.map((frame) => `${route} ${type} ${frame}` as const),
    ),
  ]),
  "resident wide frame empties and refills",
  "streamed wide frame empties and refills",
  "beyond 2^53",
  "mixed signs",
  "all NULL",
] as const;

export const VARIANCE_TYPES = [
  "smallint",
  "integer",
  "bigint",
  "numeric",
  "real",
  "double precision",
] as const;
/** The inputs that separate a running mean from E(x²) − E(x)², and the transition's rules. */
export const VARIANCE_FLOATS = [
  "small",
  "near a large offset",
  "wide magnitudes",
  "NaN and infinity",
  "overflow",
] as const;

/** VAR_* and STDDEV_* in every grouped shape and window route, over every argument type. */
export const VARIANCE_REACH = [
  ...VARIANCE_TYPES.flatMap((type) =>
    (["grouped", "distinct", "filter", "rollup", "beside JSON"] as const).map(
      (shape) => `${shape} ${type}` as const,
    ),
  ),
  ...VARIANCE_TYPES.flatMap((type) =>
    (["resident", "streamed"] as const).flatMap((route) =>
      INTEGER_AVG_WINDOW_FRAMES.map((frame) => `${route} ${type} ${frame}` as const),
    ),
  ),
  ...(["grouped", "resident", "streamed"] as const).flatMap((route) =>
    VARIANCE_FLOATS.map((data) => `${route} ${data}` as const),
  ),
  "NULL for one value",
  "22003",
] as const;

/** Casts to an array type: where the array comes from, by what its elements are cast to. */
export const ARRAY_CAST_SOURCES = [
  "constructor",
  "empty constructor",
  "nested constructor",
  "column members",
  "text literal",
  "array column",
  "parameter",
] as const;
export const ARRAY_CAST_ELEMENTS = [
  "smallint",
  "int",
  "bigint",
  "numeric",
  "double precision",
  "text",
  "boolean",
] as const;
export const ARRAY_CAST_REACH = [
  ...ARRAY_CAST_SOURCES.flatMap((source) =>
    ARRAY_CAST_ELEMENTS.map((element) => `${source} as ${element}[]` as const),
  ),
  ...(["ANY", "ALL"] as const).flatMap((quantifier) =>
    (["empty", "parameter", "NULL member", "NULL operand"] as const).map(
      (shape) => `${quantifier} over ${shape}` as const,
    ),
  ),
  "stored",
  "unnested",
  "refused",
] as const;

/** DISTINCT scalar aggregates in the operator that builds a group's array, text or JSON. */
export const DISTINCT_SIBLING_TYPES = [
  "integer",
  "bigint",
  "numeric",
  "real",
  "double precision",
  "text",
  "date",
  "jsonb",
] as const;
export const DISTINCT_SIBLINGS = [
  "array_agg",
  "string_agg",
  "json_agg",
  "jsonb_object_agg",
] as const;
export const DISTINCT_SIBLING_REACH = [
  ...DISTINCT_SIBLING_TYPES.map((type) => `count ${type}` as const),
  ...DISTINCT_SIBLINGS,
  "grouped",
  "ungrouped",
  "rollup",
  "FILTER",
  "NULL only group",
  "repeat across sorted batches",
  "no rows",
] as const;

export const TIME_ARITHMETIC_FORMS = [
  "time + interval",
  "interval + time",
  "time - interval",
  "time - time",
] as const;
/** TIME arithmetic: each operator over columns, constants and parameters, and where it wraps. */
export const TIME_ARITHMETIC_REACH = [
  ...TIME_ARITHMETIC_FORMS.flatMap((form) =>
    (["columns", "constants", "parameters"] as const).map((from) => `${form}, ${from}` as const),
  ),
  "wraps past midnight",
  "wraps before midnight",
  "ignores months and days",
  "24:00:00",
  "negative difference",
  "NULL",
  "22008",
] as const;

export const LIKE_ESCAPE_OPERATORS = [
  "LIKE",
  "ILIKE",
  "NOT LIKE",
  "NOT ILIKE",
  "SIMILAR TO",
  "NOT SIMILAR TO",
] as const;
export const LIKE_ESCAPES = [
  "a character",
  "a computed character",
  "a parameter",
  "a column",
  "a backslash",
  "nothing",
  "two characters",
  "NULL",
] as const;
/** What stands after ESCAPE, under each pattern operator. */
export const LIKE_ESCAPE_REACH = [
  ...LIKE_ESCAPE_OPERATORS.flatMap((operator) =>
    LIKE_ESCAPES.map((escape) => `${operator}, ${escape}` as const),
  ),
  "an escaped wildcard",
  "a trailing escape",
  "22025",
] as const;

export const MERGE_SOURCES = ["VALUES", "query", "table", "view"] as const;
/** What a MERGE reads from, with its columns renamed by the alias and not, by what it does. */
export const MERGE_SOURCE_REACH = [
  ...MERGE_SOURCES.flatMap((source) =>
    (["named", "renamed"] as const).map((columns) => `${source}, ${columns}` as const),
  ),
  "update",
  "delete",
  "insert",
  "nothing",
  "21000",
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

/** Scalar consumers of an exact mean crossing the UNION ALL of grouping sets. */
export const AVG_GROUPING_PROJECTIONS = [
  "cast",
  "coalesce numeric",
  "coalesce text",
  "is null",
  "arithmetic",
  "having count",
  "having avg",
] as const;
export const AVG_GROUPING_INPUTS = ["populated", "empty", "where false"] as const;
export const AGGREGATE_REGISTRY_GROUPING_CAST_REACH = AVG_GROUPING_PROJECTIONS.flatMap(
  (projection) => AVG_GROUPING_INPUTS.map((input) => `${projection} over ${input}` as const),
);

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

export const WINDOW_FLOAT_SQL_DEMAND_REACH = [
  "LIMIT",
  "OFFSET",
  "existing order",
  "result sort",
  "whole partition",
  "top-k filter",
] as const;

/** Every generated decimal frame runs all four functions on both native routes. */
export const WINDOW_DECIMAL_SQL_REACH = (["resident", "streamed"] as const).flatMap((route) =>
  (["default", "rows", "range", "groups"] as const).flatMap((unit) =>
    (["scale zero", "mixed scales", "specials", "all NULL"] as const).map(
      (data) => `${route}, ${unit}, ${data}` as const,
    ),
  ),
);

export const WINDOW_GROUPED_RADIX_REACH = [
  "empty input",
  "one partition",
  "multiple partitions with a filtered-out partition",
] as const;

export const WINDOW_POSITION_OFFSETS = [
  "1",
  "2147483647", // 2^31 − 1
  "2147483648", // 2^31
  "4294967296", // 2^32
  "9007199254740992", // 2^53
  "9223372036854775807", // max int8
] as const;
export const WINDOW_DECIMAL_BOUNDARY_REACH = {
  "frame numerator": [
    "fits",
    "fits only at frame scale",
    "overflow",
    "cancelled",
    "moving prefix",
    "moving overflow",
    "moving cancelled",
  ],
  "ROWS and GROUPS index": (["ROWS", "GROUPS"] as const).flatMap((unit) =>
    WINDOW_POSITION_OFFSETS.flatMap((offset) =>
      (["PRECEDING", "FOLLOWING"] as const).map(
        (direction) => `${unit} ${offset} ${direction}` as const,
      ),
    ),
  ),
} as const;

/** SQL shift overload resolution, per-row evaluation and untyped argument contexts. */
export const WINDOW_SHIFT_SQL_REACH = [
  "lag",
  "lead",
  "partitions",
  "negative offset",
  "zero offset",
  "NULL offset",
  "row offset",
  "row default",
  "numeric common type",
  "float common type",
  "unknown default",
  "NULL default",
  "text default",
  "int64 exact",
  "lazy default",
  "parameter offset",
  "parameter default",
  "no ORDER BY",
  "invalid offset type",
  "default demand",
] as const;

export const WINDOW_SHIFT_DELIVERY_REACH = [
  "resident",
  "streamed",
  "lag",
  "lead",
  "NULL values",
  "page boundary",
  "default after demand",
] as const;

/** Current-row offset expressions must obey downstream window demand. */
export const WINDOW_OFFSET_DEMAND_REACH = [
  "offset coercion errors",
  "lag",
  "lead",
  "zero demand",
  "error demanded",
  "error after demand",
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
] as const;

/** Partition/order reuse must preserve global ordering and incremental frame demand. */
export const WINDOW_PARTITION_DEMAND_REACH = [
  "sum",
  "avg",
  "computed partition",
  "nullable partitions",
  "ascending",
  "descending",
  "matching order",
  "partition prefix",
  "mismatching order",
  "full ordered result",
  "multiple partition keys",
  "earlier partitions meet the limit",
  "a later partition overflows",
] as const;

/** next/testing/window-partition-demand.test.ts: where an error or a sequence step waits past a LIMIT. */
export const LIMIT_DEMAND_REACH = [
  "an error in a filter",
  "an error in a projection",
  "a sequence step in a filter",
  "a sequence step in a projection",
  "the limit met before the error",
  "the error met before the limit",
  "rows of small partitions",
  "rows of a sort",
  "rows of a join",
  "rows of UNION ALL",
  "an error in a join key before the limit",
  "an error in a join key after the limit",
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

/** Window queries at table sizes around the memory limit (testing/window-memory-sweep.test.ts). */
export const WINDOW_MEMORY_REACH = [
  "in memory",
  "spilled",
  "spilled without a streamed form",
  "cannot fit",
] as const;

/** Complete owner validation and private selective materialization are independently observed. */
export const VALIDATED_ROOT_REACH = [
  "owner isolation",
  "warm hit skips all validation",
  "only selected columns materialize",
  "many-alias selection stays funded",
  "fresh ref and statistic ownership",
  "pinned roots remain charged",
  "full reference identity",
  "optional refusal preserves ordinary minimum",
  "owned encoded bytes survive source release",
  "unselected corruption refused",
  "complete eager equality",
  "Buffer inputs own a tight copy",
  "concurrent admission drains",
  "cancelled borrower hands off or releases",
  "zero charges and detached binding",
] as const;

export const VALIDATED_ROOT_PRESSURE_REACH = [
  "optional workspace refused synchronously",
  "ordinary native bound unchanged",
  "no optional FIFO wait",
  "zero charges after fallback",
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

export const STAR_EDGE_REACH = ["ready", "blocked", "cancel", "map-error", "push-error"] as const;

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

export const STAR_FLOAT_REACH = [
  "sum",
  "avg",
  "min",
  "max",
  "sxx",
  "nulls",
  "finite",
  "special",
  "overflow",
  "empty",
  "batch boundary",
  "nonempty",
  "identical native sequence",
  "bit exact result",
  "PG ordered transitions",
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

/** Compound set/join progress with a separate grant retaining all shared headroom. */
export const COMPOUND_PROGRESS_REACH = [
  "EXCEPT repeated parameter",
  "join repeated parameter",
  "EXCEPT literal",
  "EXCEPT stored",
  "EXCEPT",
  "EXCEPT ALL",
  "duplicates",
  "join INNER",
  "join LEFT",
  "join RIGHT",
  "join FULL",
  "join RIGHT empty probe",
  "join stored",
  "join residual payload",
  "join RIGHT empty payload",
  "semi",
  "anti",
  "mark",
  "PG exact",
  "all ordinary credit occupied",
  "cleanup",
  "large recursive join",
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

/** Every physical key occurrence must be prepaid, including duplicate input indexes. */
export const JOIN_REPEATED_PROGRESS_REACH = [
  "inner",
  "left",
  "right",
  "full",
  "semi",
  "anti",
  "mark",
  "unique positions",
  "duplicated position",
  "repeated position",
  "asymmetric repetitions",
  "arena boundary",
  "seventeen repeats",
  "fixed repeats with large payload",
  "partitioned four MB key page",
  "forwarded distinct-key partition",
  "small key large payload",
  "encoded repeated correlation",
  "retired grant and private restore lane",
  "selected dictionary",
  "ordinary credit occupied",
  "observed chunk and loan",
  "PG exact",
  "zero resources",
] as const;

export const JOIN_REPEATED_SQL_REACH = [
  "inner",
  "left",
  "right",
  "full",
  "stored source",
  "repeated parameter",
  "asymmetric repeated predicates",
  "cross-field grid",
  "single-row source envelope",
  "ordinary credit occupied",
  "small key large payload",
  "32 MiB cap",
  "independent key and payload slots",
  "independent key and payload literals",
  "8 MiB literal cap",
  "PG exact",
  "zero resources",
] as const;

/** Pressure restore sizes each owned slot independently, in its original position. */
export const OWNED_PARAMETER_COLUMN_BOUNDS_REACH = [
  "independent slot bounds",
  "original slot order",
  "phase binding bounds",
] as const;

/** Native window emission shares prepaid workspace under complete competing admission. */
export const WINDOW_PEER_PRESSURE_REACH = [
  "jsonb",
  "array",
  "all credit occupied",
  "unpressured",
] as const;

export const JSON_AGGREGATE_REACH = [
  "object aggregation",
  "array aggregation",
  "JSON",
  "JSONB",
  "ascending",
  "descending",
  "empty input",
  "all NULL values",
  "omit NULL values",
  "duplicate object keys",
  "unique object keys",
  "exact text",
  "UTF8 key order",
  "scalar subquery value",
] as const;

export const JSON_AGGREGATE_CAP_REACH = [
  "exact cap divided by two succeeds",
  "first byte above boundary refuses",
  "JSON",
  "JSONB",
  "small inputs large aggregate",
  "zero resources",
] as const;

export const JSON_AGGREGATE_PRESSURE_REACH = JSON_CONSTRUCT_PRESSURE_REACH;

export const JSON_AGGREGATE_TYPED_REACH = [
  "int4",
  "numeric",
  "float4",
  "float8",
  "json",
  "jsonb",
  "descending",
  "ascending",
  "FILTER",
  "empty group",
  "ordinary siblings",
  "exact text",
  "DISTINCT typed scalar",
] as const;

export const JSON_AGGREGATE_GROUP_REACH = [
  "sixteen groups",
  "thirty-two groups",
  "observed native sort spill",
  "ordered nonuniform members",
  "ordinary sibling",
  "exact PG text",
  "zero resources",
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

export const JSON_BATCH_REACH = [
  "constant keys",
  "column keys",
  "duplicate constant keys",
  "record",
  "array",
  "array without NULLs",
  "document cast",
  "JSON read",
  "column selector",
  "escapes past the batch's bound",
  "wide coefficient",
  "selected rows",
  "row error",
  "spooled plan",
  "every slice due",
  "a refused growth",
] as const;

/** Columns of number text cast to each number type (next/testing/text-casts-pglite.test.ts). */
export const NUMBER_TEXT_REACH = [
  "integers",
  "floating point",
  "numeric",
  "a declared scale",
  "plain digits",
  "past 15 digits",
  "negative zero",
  "another spelling",
  "refused 22P02",
  "refused 22003",
] as const;

/**
 * Values joined into text (next/testing/joined-text-pglite.test.ts): the operators and functions,
 * the kinds of their operands, and where the text is used.
 */
export const JOINED_TEXT_REACH = [
  "several operators",
  "nested on the right",
  "cast operand",
  "computed operand",
  "constant operand",
  "NULL constant",
  "cast",
  "concat",
  "concat_ws",
  "separator from a column",
  "format",
  "format with other fields",
  "length",
  "coefficient past a double",
  "year outside 1 to 9999",
  "selected",
  "filter",
  "group",
  "order",
  "stored rows",
  "recent rows",
  "row error",
  "spooled plan",
  "every slice due",
] as const;

/** TO_CHAR (next/testing/to-char-pglite.test.ts): what a template holds and the values it takes. */
export const TO_CHAR_REACH = [
  "field without padding",
  "ordinal suffix",
  "suffix after a prefix",
  "SP",
  "quote after a backslash",
  "quoted text",
  "week or day of the year",
  "number",
  "number without padding",
  "anchored sign",
  "MI",
  "comma",
  "zero before the point",
  "float",
  "template from a column",
  "template refused",
  "grouping key",
  "spooled plan",
] as const;

/** Text functions (next/testing/text-functions-pglite.test.ts): arguments and the text they take. */
export const TEXT_FUNCTION_REACH = [
  "case past ASCII",
  "argument from a column",
  "NULL argument",
  "empty argument",
  "negative argument",
  "argument past ASCII",
  "few distinct values",
  "long values",
  "field from the end",
  "digest",
  "call refused",
  "grouping key",
  "some rows of a batch",
  "spooled plan",
] as const;

/** Regular expressions against PostgreSQL (next/testing/regex-pglite.test.ts). */
export const REGEX_REACH = [
  "match",
  "substring",
  "replace",
  "every match replaced",
  "group in the replacement",
  "groups",
  "anchored",
  "word boundary",
  "pattern past ASCII",
  "pattern from a column",
  "grouping key",
  "spooled plan",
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
] as const;

/** DISTINCT and ORDER BY aggregates in groups (next/testing/distinct-groups-pglite.test.ts). */
export const DISTINCT_GROUPS_REACH = [
  "sum of a set",
  "joined",
  "array",
  "JSON array",
  "ordered set",
  "ordered values",
  "several over one argument",
  "set of pairs",
  "a set before a set of pairs",
  "beside a plain aggregate",
  "FILTER",
  "one group",
  "group sorted on disk or in runs",
  "spooled plan",
] as const;

export const ORDERED_SET_GROUPS_REACH = [
  "mode",
  "a value at a rank",
  "between two values",
  "NUMERIC expression",
  "more digits than a number holds",
  "interval",
  "descending",
  "NULL fraction",
  "fraction refused",
  "one group",
  "counted",
  "counting ended",
  "group sorted on disk or in runs",
  "spooled plan",
] as const;

export const VALUE_COUNTS_REACH = [
  "small group",
  "used again",
  "table freed after a long group",
  "ended in a batch",
  "values left in the batch",
] as const;

export const WINDOW_NUMERIC_REACH = [
  "as integers",
  "value by value",
  "sum",
  "avg",
  "min",
  "max",
  "sum past a safe integer",
  "running frame",
  "ROWS",
  "GROUPS",
  "RANGE",
  "rows excluded",
  "long frame",
  "empty frame",
  "partitions",
  "stops and resumes",
  "zeros as extremes",
  "zeros as extremes, running",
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

export const JSON_GROUP_REACH = [
  "one row a group",
  "several groups a batch",
  "group across batches",
  "group longer than a fragment",
  "value longer than a fragment",
  "ordered members in memory",
  "externally sorted members",
  "repeated member keys",
  "repeated member keys in memory",
  "omitted NULL members",
  "ordered input",
  "array",
  "array of arrays",
  "string",
  "NULL elements",
  "empty group",
  "NULL key error",
  "repeated key error",
  "constructor over an aggregate",
  "spooled plan",
  "every slice due",
] as const;

export const JSON_BLOB_REACH = [
  "multiple native pages",
  "forward byte order",
  "zero resources",
] as const;

export const JSON_RECORD_REACH = [
  "pretty record",
  "compact record",
  "nested ROW",
  "JSONB record",
  "present all-NULL row",
  "absent outer row",
  "aggregate record separators",
  "exact PG text",
  "scalar subquery value",
  "quoted row name",
  "unquoted row name",
] as const;

export const JSON_BLOB_LIFETIME_REACH = [
  "pending visitor",
  "close waits",
  "visitor fault",
  "visitor resumes",
  "zero resources",
] as const;

export const JSON_AGGREGATE_PARENT_REACH = [
  "retaining join",
  "retaining window",
  "bound true",
  "bound false",
  "consumed build arm",
  "JSONB",
  "JSON",
  "exact text",
  "zero files",
] as const;

export const JSON_AGGREGATE_FILTER_REACH = [
  "kept error",
  "false mask",
  "NULL mask",
  "value expression",
  "key expression",
  "ordering expression",
  "JSON",
  "JSONB",
  "mixed accepted and rejected rows",
  "PG rows or SQLSTATE",
  "filter error before value error",
] as const;

export const JSON_AGGREGATE_KEY_REACH = [
  "scalar",
  "object",
  "array",
  "one fractional zero",
  "several fractional zeros",
  "PG semantic equal pairs",
  "JSONB key",
  "SQL array key",
  "numeric array scale equality",
  "exact PostgreSQL groups",
  "zero spill files",
] as const;

export const JSON_RECORD_NAMES_REACH = [
  "duplicate",
  "dotted",
  "case-sensitive",
  "embedded quote",
  "mixed labels",
  "derived",
  "CTE",
  "wildcard",
  "nested record",
  "hidden ORDER BY",
  "DISTINCT",
  "CTE column list",
  "derived column list",
  "window fields",
  "literal UNION ALL",
  "aliased wildcard",
  "computed fields",
  "typed fields",
  "pretty",
  "compact",
  "exact JSON and JSONB text",
] as const;

export const JSON_AGGREGATE_SMALL_CAP_REACH = [
  "json_agg",
  "jsonb_agg",
  "json_object_agg",
  "jsonb_object_agg",
  "four MiB cap",
  "larger small cap",
  "empty aggregate",
  "nonempty aggregate",
  "zero resources",
  "tiny JSONB group key",
] as const;

export const JSON_GROUP_ROW_PRESSURE_REACH = [
  "observed spilled representative",
  "no retained key loan",
  "observed loan repaid",
  "semantic JSONB key",
  "semantic interval array key",
  "observed loan within compiled envelope",
  "byte text key",
  "multibyte key",
  "ASCII key",
  "cancel next restore",
  "restore for output",
  "exact PG equality",
  "zero resources",
] as const;

export const JSON_GROUP_SQL_PRESSURE_REACH = [
  "ordinary credit occupied",
  "async initial group admission",
  "producer credit occupied",
  "delivery credit occupied",
  "wide retained TEXT key",
  "wide semantic JSONB key",
  "expanded JSONB key",
  "exact PG aggregate",
  "observed spill",
  "zero resources",
] as const;

/** Independent field widths keep semantic grouping from inheriting payload copies. */
export const JSON_GROUP_WIDTH_REACH = [
  "payload wider than key",
  "key at least payload width",
  "65536-byte payload",
  "other payload width",
  "wide restored payload tiny key",
  "tiny key",
  "wide key",
  "sixteen MiB cap",
  "independent small cap",
  "exact PostgreSQL output",
  "zero resources",
  "expanding numeric key",
  "ordinary canonical key",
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

/** Actual grouping consumers own key operands; unrelated lanes and delivery do not. */
export const JSON_GROUP_SCOPED_REACH = [
  "one key",
  "four distinct keys",
  "ASCII keys",
  "UTF8 keys",
  "multiple inputs",
  "competing credit includes reserve",
  "observed spill",
  "sixteen MiB cap",
  "exact PG output",
  "zero resources",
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

/** Additional consumer phases keep their independent cap and pressure reach explicit. */
export const JSON_GROUP_CONSUMER_REACH = {
  single: ["single input", "ten MiB cap"],
  composed: ["thirty-two MiB cap"],
  ordered: ["structural aggregate ORDER BY"],
  parent: ["two groups", "parent consumer pressure"],
  sort: ["sort"],
  window: ["window", "bounded window key range"],
  opaque: [
    "opaque aggregate result",
    "small result",
    "large result",
    "ASCII literal",
    "UTF8 literal",
    "two groups",
    "four groups",
    "twelve MiB cap",
    "sixteen MiB cap",
    "parent consumer pressure",
    "competing credit includes reserve",
    "observed spill",
    "exact PG output",
    "zero resources",
  ],
} as const;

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

/** Independent histories retain the streamed ring's exact capacity boundary under coverage. */
export const WINDOW_RING_GROWTH_CASES = [
  { rows: 16_383, state: "below 16384 rows" },
  { rows: 16_384, state: "at 16384 rows" },
  { rows: 16_385, state: "above 16384 rows" },
  { rows: 30_000, state: "original 30000-row partition" },
] as const;

export const AGG_WIDE_PROGRESS_REACH = [
  "repeated parameter",
  "distinct parameters",
  "UTF8 widths",
  "ASCII widths",
  "pinned ordinary room",
  "bounded sort loan",
  "PG exact",
  "partial staged row",
  "cancelled loan",
] as const;

export const AGG_ADMISSION_PEAK_REACH = [
  "distinct",
  "one key",
  "sixteen keys",
  "eight key witness",
  "twelve key witness",
  "short",
  "null-prefix",
  "direct",
  "max",
  "case",
  "nullif",
  "UTF8",
  "ASCII",
  "near parent peak",
  "32MiB short witness",
  "64MiB restore witness",
  "PG exact",
  "peak no higher",
  "zero",
  "nested",
  "nullable-max",
  "max not sum",
  "small output lane",
] as const;

export const AGG_STEP_PEAK_REACH = [
  "raw restore pages",
  "saved prefix",
  "distinct keys",
  "repeated keys",
  "repinned after admission",
  "restore",
  "shared peak",
  "trim live key",
  "cancel live key",
  "PG exact",
  "UTF8",
  "ASCII",
  "one logical wide key",
  "sixteen logical keys",
  "zero",
] as const;

export const AGG_PACKED_BINDINGS_REACH = [
  "computed key",
  "logical aliases",
  "distinct params",
  "typmod preserved",
  "nulls",
  "remapped arguments",
  "PG exact",
] as const;

export const AGG_COLUMN_PROGRESS_REACH = [
  "one key",
  "sixteen keys",
  "NULL",
  "ASCII",
  "UTF8",
  "pinned",
  "PG exact",
  "zero",
] as const;

export const AGG_CALL_PROGRESS_REACH = [
  "max",
  "min",
  "omitted extrema DISTINCT",
  "wide extrema DISTINCT",
  "preceding DISTINCT",
  "following DISTINCT",
  "wide DISTINCT",
  "ASCII",
  "UTF8",
  "pinned competitor",
  "transition loan",
  "PG exact",
  "cancelled",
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
  // #82 round 6: a preparation that waits releases its recipe (and the recipe's grant) first.
  "waiting attempt holds no lease",
] as const;

/** Source ownership is checked after native column reads, not just before admission. */
export const SOURCE_MIDSCAN_REACH = [
  "after first column",
  "after second column",
  "publication during scan",
  "observed compaction",
  "writer close retains charged source",
  "snapshot release during scan",
  "cancellation during scan",
  "source recipe returns borrow after execution",
  "last pin returns retained charge",
  "two reader release fence",
  "exact PostgreSQL rows",
  "zero query resources",
] as const;

/** Each fixed key-count cell generates independent widths/payloads and real pressure. */
export const JSON_GROUP_STEP_REACH = [
  "sixteen MiB cap",
  "all competing credit occupied",
  "exact PostgreSQL text",
  "wide payload",
  "tiny payload",
  "UTF8",
  "ASCII",
  "FILTER",
  "unfiltered",
  "SQL NULL key",
  "nonnull keys",
  "multiple inputs",
  "observed spill",
  "zero resources",
] as const;

/** Every literal/computed key count is a permanent step-peak generator dimension. */
export const JSON_GROUP_STEP_COUNTS_REACH = [
  "keys 1",
  "keys 2",
  "keys 3",
  "keys 4",
  "keys 5",
  "keys 6",
  "keys 7",
  "keys 8",
  "keys 9",
  "keys 10",
  "keys 11",
  "keys 12",
  "keys 13",
  "keys 14",
  "keys 15",
  "keys 16",
] as const;

/** Nested structural controls must never exceed the frozen fitting main peaks. */
export const JSON_GROUP_NESTED_PEAK_REACH = [
  "wide first key",
  "wide middle key",
  "wide last key",
  "uniform widths",
  "UTF8",
  "ASCII",
  "ascending aggregate",
  "descending aggregate",
  "NULL first key",
  "NULL middle key",
  "NULL last key",
  "sixteen MiB",
  "nested keys",
  "exact PostgreSQL text",
  "no peak rise",
  "zero resources",
] as const;

/** New widths/container depths and NULL-group layouts, beyond frozen peak controls. */
export const JSON_GROUP_NESTED_GENERATED_REACH = [
  "one key",
  "multiple keys",
  "six keys",
  "wide widths",
  "narrow widths",
  "shallow nesting",
  "nested containers",
  "deep nesting",
  "SQL NULL groups",
  "no NULL groups",
  "multiple NULL groups",
  "ASCII",
  "UTF8",
  "ICU aggregate order",
  "numeric aggregate order",
  "observed resident cache",
  "decoded cache retired",
  "unused growth returned",
  "new random shape",
  "exact PostgreSQL text",
  "zero resources",
] as const;

/** Shared FTS v1 semantics independently checked against shipped SQL before native wiring. */
export const FTS_SHARED_REACH = [
  "filtered ranking retains whole-corpus stats",
  "whole corpus includes NULL/empty rows",
  "cross-column AND",
  "prefix df union",
  "repeated query terms",
  "empty query and NULL truth",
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

export const EXPRESSION_FENCE_REACH = [
  "shallow ambient stack",
  "join key",
  "sort key",
  "cancelled suspension",
  "helper close fence",
  "no post-cancel rows",
  "cleanup zero",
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

export const CATALOG_TREE_REACH = [
  "exact fragments",
  "parent summary refused",
  "page offset refused",
  "early return cleanup",
  "cancellation cleanup",
  "zero resources",
] as const;

export const CATALOG_RECYCLE_REACH = [
  "publish-held sequence reservation",
  "deferral observed",
  "reserved values durable",
] as const;

export const CATALOG_REVIEW_REACH = [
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

export const LISTED_REOPEN_CATALOG_REACH = [
  "native catalog",
  "single publication",
  "multiple publications",
  "audit",
  "no IO charge",
] as const;

/** Native scan FTS: query grammar and snapshot-corpus statistics are separate axes. */
export const FTS_SCAN_REACH = [
  "whole corpus",
  "NULL empty",
  "prefix union",
  "Unicode",
  "duplicate terms and columns",
  "parameters",
  "schema and wildcard rebind",
  "numeric display width",
] as const;

export const FTS_SCAN_PRESSURE_REACH = [
  "competing grant",
  "spill",
  "df union",
  "backpressure",
  "exact scores",
  "drained",
] as const;

export const FTS_RENDER_REACH = [
  "versioned",
  "TIME canonical",
  "ARRAY canonical",
  "JSON SQL text",
  "JSONB SQL text",
  "NULL elements and escaping",
  "shipped unchanged",
] as const;

export const FTS_SQL_PRESSURE_REACH = [
  "wide FTS projection",
  "shipped exact",
  "all credit occupied",
  "native SQL spill",
  "drained",
] as const;

export const FTS_JSON_REACH = [
  "nested",
  "siblings",
  "CASE demand",
  "owned parameters across cut",
  "drained",
] as const;

/** testing/retained-key-read-generated.test.ts (#82 review, P3). */
/** next/testing/retained-key-admission.test.ts (#82 round 3 review, P2). */
/** testing/retained-recipe-phase.test.ts (#82 round 4 review, P1). */
export const RETAINED_RECIPE_PHASE_REACH = [
  "a restore refused",
  "a restore served",
  "a retained recipe closed at the phase",
  "a 3 MiB parameter",
  "two keys",
] as const;

export const RETAINED_KEY_ADMISSION_REACH = [
  "shape one row",
  "shape chunks",
  "shape stored and resident",
  "shape two memtables",
  // #82 round 4 review (P2): mixed keys beside many stored groups.
  "shape many groups",
  "form key",
  "form in",
  "form mixed",
  // #82 round 6 review (P1s): keys spread over chunks and groups; an aggregate over the retained
  // chunk; an unselected wide row beside the key; free credit at retention's boundary beside a
  // writer's holding.
  "form spread",
  "form aggregate",
  "a wide unselected row beside the key",
  "room below a whole recipe",
  "room between the recipes",
  "beside a writer, rows",
  "beside a writer, refused",
  "beside another holder, rows",
  "beside another holder, waited",
  // #82 round 5 review (P2): twelve one-segment tables in one UNION, each recipe charged.
  "shape fanout",
  "fanout charged",
  "retention lowered the need",
  "retention needed no more",
  // #82 round 8 review (P1): copies of the read 0 and 1 ms apart take turns, each served.
  "staggered 0 ms apart",
  "staggered 1 ms apart",
  "staggered reads took turns",
] as const;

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

export const FTS_CANCEL_REACH = [
  "append suspended",
  "source still charged",
  "closed fenced",
  "drained",
] as const;

export const FTS_WRITE_REACH = [
  "UPDATE",
  "DELETE",
  "whole statement corpus",
  "parameters and threshold",
  "fresh inserted corpus",
] as const;

export const FTS_QUERY_REACH = [
  "static query source",
  "bounded terms",
  "UTF16 truncation",
  "charged metadata",
  "constant parsed once",
  "drained",
] as const;

/** Renderer-v2 array output uses PG's character length and array_out quoting. */
export const FTS_ARRAY_RENDER_REACH = [
  "leading whitespace",
  "trailing whitespace",
  "ASCII whitespace",
  "Unicode whitespace",
  "exact PostgreSQL text",
  "below character limit",
  "at character limit",
  "above limit refused",
  "BIGINT encoded over64KiB",
  "MATCH BM25 SQL",
  "drained",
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

export const FTS_SELECTOR_REACH = [
  "reader16 barrier",
  "writer16 barrier",
  "manifest19 barrier",
  "commit body10",
  "wide sequence preserved",
  "checksummed roundtrip",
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
export const FTS_STORAGE_REACH = [
  "early close",
  "IO failure",
  "root",
  "directory",
  "terms branch",
  "postings branch",
  "documents branch",
  "delta branch",
  "exact graph",
  "orphan excluded",
  "parent bounds",
  "cancel",
  "write fence",
  "read fence",
  "drained",
] as const;

export const FTS_CATALOG_FEATURE_REACH = [
  "duplicate supported",
  "out of order",
  "future typed",
] as const;

export const FTS_REFERENCE_GUARD_REACH = [
  "checksummed oversized root",
  "beyond generic read cap",
  "outside extent",
  "zero length",
  "negative offset",
  "fractional length",
  "unsafe extent end",
  "invalid checksum",
  "nonfinite",
  "legal boundary reaches IO",
  "all five grammars",
  "initial walker root",
  "no allocation or IO",
] as const;

export const FTS_TERM_FENCE_REACH = [
  "equal fences multiple terms",
  "singleton distinct fences",
  "reversed fences",
  "adjacent prefix capacity",
  "maximum length interval capacity",
  "ftsTerms",
  "ftsRoot",
  "ftsDelta",
  "exact boundary accepted",
  "raw surrogate",
  "NUL code unit",
  "no child read needed",
  "drained",
] as const;

export const ORDERED_WIDE_REACH = [
  "aliases",
  "distinct bindings",
  "16 keys",
  "12 keys",
  "pinned",
  "top-N",
  "full sort",
  "PG exact",
  "zero",
] as const;

export const SEQUENCE_SQL_REACH = [
  "array in any order",
  "string in any order",
  "element modifiers",
  "string",
  "typed array",
  "NULL element",
  "empty input",
  "DISTINCT",
  "ORDER BY",
  "groups",
  "FILTER",
  "PG exact",
  "zero",
] as const;

export const ARRAY_CONCAT_REACH = [
  "derived boundary",
  "bounds 54000",
  "prepend 22003",
  "charged output",
  "cat",
  "append",
  "prepend",
  "NULL",
  "empty",
  "multidimensional",
  "lower bound",
  "constant",
  "dimension error",
  "PG exact",
  "zero",
] as const;

export const SEQUENCE_PRESSURE_REACH = [
  "independent aliases",
  "string",
  "array",
  "concat",
  "pinned",
  "handoff",
  "cancel",
  "expansion",
  "PG exact",
  "zero",
] as const;

export const SEQUENCE_CAP_REACH = [
  "string",
  "array",
  "NULL bitmap",
  "exact boundary",
  "next byte refuses",
  "zero",
] as const;

export const SEQUENCE_BYTES_REACH = [
  "empty",
  "large",
  "shared prefix",
  "caller mutation",
  "PG exact",
  "zero",
] as const;

export const SEQUENCE_ARRAY_INPUT_REACH = [
  "bounds precedence",
  "bounds 54000",
  "numeric scale equality",
  "DISTINCT",
  "same",
  "null",
  "empty",
  "mismatch",
  "multidim",
  "PG exact",
  "bounds",
  "FILTER",
  "DESC",
  "zero",
] as const;

export const SEQUENCE_PREFIX_REACH = [
  "grouped prefix",
  "54000",
  "22003",
  "pinned",
  "ordinary",
  "prefix",
  "first row",
  "zero",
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

/** next/testing/scan-interval.test.ts: scans of wide rows that read fewer rows at once. */
export const SCAN_INTERVAL_REACH = [
  "shorter interval",
  "whole interval",
  "stored groups",
  "recent rows",
  "updated rows",
  "deleted rows",
  "every row",
  "range of rows",
  "scattered rows",
  "no row",
  "LIMIT",
  "GROUP BY",
  "join",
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

/** A fixed-width hash pass with nothing but its minimum (next/exec/agg/hybrid-fixed-minimum.test.ts). */
export const HYBRID_FIXED_MINIMUM_REACH = [
  "groups set aside",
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

/** next/testing/operator-minimum-pglite.test.ts: each operator with no more than its minimum. */
export const OPERATOR_MINIMUM_REACH = [
  "GROUP BY",
  "one group",
  "DISTINCT",
  "DISTINCT ON",
  "join",
  "semi join",
  "window",
  "ORDER BY",
  "set operation",
  "alone",
  "once per row",
  "beside another nested plan",
  "a hash aggregate that cannot hand over",
] as const;

/** `next/testing/flush-beside-waiting-read.test.ts`: a flush short of memory beside a read. */
export const FLUSH_BESIDE_READ_REACH = [
  "the flush started over, and the read waited for it",
  "hundreds of memtables",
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

export const CONCAT_SLICE_REACH = ["complete", "cancel", "bitmap yield", "zero"] as const;

export const TEXT_OUTPUT_REACH = [
  "numeric past the stored limit",
  "int2",
  "int4",
  "int8",
  "numeric",
  "float4",
  "float8",
  "boolean",
  "date",
  "time",
  "timestamp",
  "timestamptz",
  "interval",
  "uuid",
  "json",
  "jsonb",
  "array",
  "NULL",
  "numeric scale",
  "24:00",
  "infinity",
  "direct",
  "derived",
  "CTE",
  "PG exact",
  "zero",
] as const;

export const ARRAY_TEXT_OUTPUT_REACH = [
  "enum",
  "numeric specials",
  "mixed lower bounds",
  "text",
  "bytes",
  "scalar elements",
  "numeric scale",
  "boolean t/f",
  "PG float",
  "temporal elements",
  "multidimensional",
  "bounds",
  "NULL array",
  "NULL elements",
  "empty array",
  "shared FTS",
  "PG exact",
  "zero",
] as const;

export const TEXT_OUTPUT_PRESSURE_REACH = [
  "array",
  "numeric",
  "bytes",
  "PG exact",
  "cancel",
  "pinned",
  "handoff",
  "independent aliases",
  "owned byte input",
  "ten MB result",
  "zero",
] as const;

export const TEXT_OPERATOR_REACH = [
  "left text",
  "right text",
  "unknown text",
  "JSONB concatenation",
  "undefined operator",
  "zero",
] as const;
export const TEXT_OUTPUT_SLICE_REACH = [
  "funded decode",
  "complete",
  "before decode yield",
  "cancel",
  "redundant sign bytes",
  "zero",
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

export const CATALOG_ENUM_REACH = [
  "NULL",
  "valid label",
  "invalid label",
  "unicode label",
  "empty label",
  "different named enum",
  "closed NULL",
  "closed valid",
  "closed invalid",
  "closed text order",
] as const;

export const CATALOG_ENUM_LABELS_REACH = [
  "valid label",
  "wide label",
  "ASCII",
  "BMP",
  "astral",
  "63 bytes",
  "64 bytes",
  "rank limit fits",
  "rank limit refused",
] as const;

export const CATALOG_ALTER_REACH = [
  "published",
  "resident",
  "old snapshot",
  "backfill",
  "rename",
  "drop",
  "reopen",
  "rollback",
] as const;

export const CATALOG_ALTER_WIDE_REACH = [
  "multipart",
  "small commit",
  "exact backfill",
  "new-schema rows",
] as const;

export const CATALOG_MIGRATION_REACH = [
  "view declaration",
  "invalid view rollback",
  "DSL number counter",
  "DSL integer counter",
  "published integer maximum",
  "resident integer maximum",
  "managed",
  "rename",
  "widen set",
  "backfill",
  "adopt counter",
  "explicit advances",
  "idempotent",
  "stale CAS",
  "NOT NULL rollback",
  "reopen",
  "unmanaged survives",
] as const;

export const CATALOG_OBJECTS_REACH = [
  "replace identity",
  "view drop dependency",
  "output compatibility",
  "duplicate output",
  "type dependency",
  "quoted view output",
  "drop type",
  "sequence dependency",
  "checkpoint restart",
  "WAL restart",
  "called restart",
  "uncalled restart",
  "drop sequence",
] as const;

export const CATALOG_MIGRATION_PUBLICATION_REACH = [
  "publication after read",
  "NULL only in suffix",
  "maximum only in suffix",
  "three chunks",
  "two chunks",
] as const;

export const CATALOG_OWNED_NAMES_REACH = [
  "collision",
  "no collision",
  "long ASCII",
  "long Unicode",
  "quoted names",
] as const;

export const CATALOG_STAGE2_DDL_REACH = [
  "index descending",
  "index ascending",
  "self FK enforcement",
  "named enum",
  "self unique",
  "self primary",
  "identity",
  "explicit integer",
  "plain",
  "case",
  "dot",
  "quote",
  "view outputs",
  "view dependency",
  "checkpoint reopen",
] as const;

export const CATALOG_TYPE_NAMESPACE_REACH = [
  "scalar builtin",
  "array builtin",
  "catalog composite",
  "pseudo builtin",
  "implicit pg_catalog first",
  "quoted alias",
  "novel custom",
] as const;

export const CATALOG_EXPRESSION_TYPES_REACH = [
  "default",
  "generated",
  "check",
  "literal data",
  "check sequence",
  "checkpoint",
  "WAL",
  "allocated IDs",
  "dangling type",
  "duplicate type",
  "noncanonical types",
] as const;

export const CATALOG_VIEW_PRUNING_REACH = [
  "plain unused",
  "unused referrer",
  "nested unused",
  "recursive unused",
  "materialized",
  "used CTE admitted",
  "ordinary query preserved",
  "replacement identity",
  "column precision",
] as const;

export const CATALOG_GENERATED_ENUM_REACH = [
  "explicit stable refused",
  "assignment allowed",
  "default allowed",
  "text",
  "varchar",
] as const;

export const CATALOG_FTS_ALTER_REACH = [
  "SQL dependency refusal",
  "direct dependency refusal",
  "rename",
  "original name",
  "checkpoint",
  "WAL",
  "scan after ALTER",
  "first column",
  "middle column",
  "last column",
] as const;

export const ALTER_DEPENDENCIES_REACH = [
  "generated",
  "generated only",
  "check",
  "view",
  "index",
  "forward drops",
  "reverse drops",
  "multiple drops",
  "short row",
  "long row",
  "quoted name",
  "checkpoint",
  "WAL",
  "referenced drop refused",
] as const;

export const DROP_COLUMN_DEPENDENTS_REACH = [
  "index on the column",
  "index leading with the column",
  "index ending with the column",
  "unique on the column",
  "unique over both columns",
  "primary key on the column",
  "own foreign key",
  "self foreign key",
  "check on the column",
  "check over both columns",
  "kept unique",
  "kept check",
  "kept foreign key",
  "no dependents",
  "view on another column",
  "refused: view",
  "refused: view of every column",
  "refused: generated column",
  "refused: referencing table",
  "refused: self reference",
  "refused: owned sequence in a view",
  "refused: owned sequence in a default",
  "owned sequence alone",
  "dropped",
  "rows",
  "empty",
  "autocommit",
  "commit",
  "rollback",
  "checkpoint",
  "WAL",
] as const;

/** A kept foreign key's support index across DROP COLUMN (#111 r2), credited from the catalog. */
export const DROP_COLUMN_FK_SUPPORT_REACH = [
  "one-column key",
  "two-column key",
  "primary key supports at CREATE TABLE",
  "UNIQUE constraint passed over at CREATE TABLE",
  "wider key's support with a nullable suffix passed over",
  "wider key's support with a nullable second suffix column passed over",
  "wider key's complete support shared",
  "second key shares the support",
  "support kept",
  "support moved to another key's built index",
  "support built at ALTER",
  "user index on the key never supports",
  "user unique index on the key never supports",
  "user index dropped after ALTER",
  "primary key's index refused at DROP INDEX",
  "referenced user's unique index refused at DROP INDEX",
  "base name taken",
  "base name free",
  "user index named like the base dropped after ALTER",
  "old spelling free: DROP 42704, CREATE succeeds",
  "two built supports at once",
  "NULL key component",
  "referenced parent refused after reopen",
  "parent delete cascaded after reopen",
  "written in the transaction",
  "built and retired in one transaction",
  "rolled back",
  "checkpoint",
  "WAL",
] as const;

/** A built foreign-key support's lifetime across ALTERs and migrations (#111 r2 gate F1). */
export const FK_SUPPORT_LIFETIME_REACH = [
  "valid support",
  "invalid support",
  "one key",
  "two keys",
  "a second key shares the support",
  "unrelated ALTER beside a valid support",
  "unrelated ALTER beside an invalid support",
  "a key removed",
  "y made NOT NULL",
  "SET NOT NULL refused",
  "referenced parent's delete cascaded",
  "checkpoint",
  "WAL",
] as const;

export const ADDED_ENUM_REACH = [
  "plain",
  "quoted",
  "checkpoint",
  "WAL",
  "type drop refused",
] as const;

export const CATALOG_VIEW_SOURCES_REACH = [
  "simple",
  "qualified",
  "derived",
  "CTE",
  "USING",
  "NATURAL",
  "nested replacement",
  "column alias list",
  "plain name",
  "quoted name",
  "checkpoint",
  "WAL",
  "reopen",
  "binding corruption refused",
] as const;

/** Which constraint owns a unique index, and what DROP INDEX of it does (UNIQUE_CONSTRAINT_INDEX_DROPPED). */
export const INDEX_OWNERSHIP_REACH = [
  "UNIQUE constraint's index",
  "user unique index",
  "with a primary key",
  "without a primary key",
  "foreign key on its column",
  "no foreign key",
  "one column",
  "two columns",
  "column UNIQUE",
  "named constraint",
  "after ALTER",
  "reopened before DROP INDEX",
  "checkpointed before DROP INDEX",
  "drop decided after a checkpointed reopen",
  "quoted names",
  "reserved-word names in a refusal",
  "direct catalog drop refused",
  "IF EXISTS refused",
  "IF EXISTS dropped",
  "primary key's index refused",
  "constraint's index refused",
  "user index dropped",
  "duplicate refused",
  "duplicate stored",
  "checkpoint",
  "WAL",
] as const;

export const ROW_RULES_REACH = [
  "dictionary",
  "flat",
  "inactive preserved",
  "CHECK false",
  "generated parity",
  "NULL passes",
  "generated CHECK dependency",
  "charged buffers",
  "selection",
  "dense",
  "OLD unchanged",
  "row error precedence",
  "expression error",
] as const;
export const ROW_RULES_FK_REACH = [
  "published source",
  "resident source",
  "OLD wrapper preserved",
  "CHECK rollback",
  "generated recomputed",
  "statement atomicity",
] as const;

export const ROW_RULE_ORDER_REACH = [
  "check",
  "generated",
  "null",
  "names",
  "success",
  "single row",
  "split batch",
  "whole batch",
  "reverse declaration",
  "forward declaration",
  "selection",
  "dense",
  "valid prefix",
  "first row failure",
  "plain name",
  "quoted name",
  "UTF8 names",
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

export const TRIGGER_PREFIX_REACH = [
  "independent pins",
  "expired writer refused",
  "published",
  "resident",
  "start view unchanged",
  "prefix rewrite",
  "foreign pin refused",
  "released pin refused",
  "rollback",
  "commit",
  "end releases pin",
  "multiple bodies",
  "one body",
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

export const TRIGGER_CATALOG_REACH = [
  "introspection",
  "repeated binding",
  "single binding",
  "global name uniqueness",
  "invalid definition refused",
  "dependency refused",
  "checkpoint",
  "WAL",
  "reopen",
  "corruption refused",
  "identity not reused",
  "owner drop",
  "insert",
  "update",
  "delete",
  "before",
  "after",
  "plain binding",
  "quoted binding",
  "positional body",
  "named body",
  "ordered bodies",
  "single body",
] as const;

export const CATALOG_FK_ACTION_REACH = [
  "duplicate update refused",
  "duplicate delete refused",
  "introspection",
  "delete omitted",
  "delete noAction",
  "delete restrict",
  "delete cascade",
  "delete setNull",
  "delete setDefault",
  "update omitted",
  "update noAction",
  "update restrict",
  "update cascade",
  "update setNull",
  "update setDefault",
  "self reference",
  "external reference",
  "named constraint",
  "inline constraint",
  "update clause first",
  "delete clause first",
  "checkpoint",
  "WAL",
  "plain column",
  "quoted column",
  "reopen",
  "invalid mode refused",
] as const;

export const TRIGGER_RESERVED_NAME_REACH = [
  "reserved refused",
  "nearby quoted allowed",
  "folded allowed",
  "UTF8 suffix",
  "shipped accepts",
  "PG accepts",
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

export const TRIGGER_PREFIX_LIFECYCLE_REACH = [
  "cancel after several batches",
  "maintenance before later cancellation",
  "borrow ends before independent pin",
  "publication with borrowed prefix",
  "merge with prefix alive",
  "flush only",
  "cancel read",
  "cancel write",
  "committed bodies",
  "multiple write batches",
  "cached and fresh rereads refused",
  "cached cursor read refused",
  "zero native retention and registrations",
  "single row batches",
  "several row batches",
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
export const TRIGGER_BUDGET_REACH = [
  "root budget",
  "body zero budget",
  "terminal negative RI budget",
  "two derived writes succeed",
  "third trigger rejected and rolled back",
  "competing credit",
  "BEFORE chain",
  "AFTER chain",
  "multiple root rows",
  "zero ownership",
] as const;

export const TRIGGER_BODY_REACH = [
  "prefix input sealed",
  "complete modify metadata",
  "binding copy retired before write",
  "native rules and PG constraint",
  "primary and cleanup errors retained",
  "PG commit",
  "multiple writer batches",
  "PG root rollback",
  "source failure",
  "apply failure",
  "cancel sealed input",
  "cancel partial write",
  "cancel image release",
  "cancel binding retirement",
  "cancel before source",
  "pin survives input retirement",
  "zero owned copies and readers",
  "pending source cancellation fenced",
  "pending retirement cancellation fenced",
  "invalid programs refuse before effects",
  "native generated NOT NULL matches PG",
] as const;

export const TRIGGER_CONTROLLER_REACH = [
  "completed command refuses more primary rows",
  "PG exact ordering",
  "parent update and RI child",
  "parent delete and RI child",
  "nested body before next statement",
  "three live frames",
  "competing grants",
  "UTF8 names across surrogate boundary",
  "old parent queue before RI child AFTER",
  "observed queue spill",
  "zero queues inputs pins and credit",
] as const;

export const TRIGGER_PREPARATION_REACH = [
  "terminal BEFORE",
  "terminal AFTER",
  "BEFORE omission refused",
  "AFTER omission refused",
  "RI route omission refused",
  "body route omission refused",
  "update route",
  "delete route",
  "terminal definition needs no compiled body",
  "zero queues copies and readers",
] as const;

export const TRIGGER_RI_UNIQUE_REACH = [
  "queue",
  "id",
  "entry",
  "no outer AFTER drain",
  "first action conflict",
  "successive actions one command",
  "two earlier action checkpoints pass",
  "PG error priority",
  "zero queues pins and credit",
] as const;

export const CATALOG_CREATE_BACKFILL_REACH = [
  "integer signed zero",
  "overridden Date methods",
  "throwing Date methods",
  "generated backfill refused before mutation",
  "boolean",
  "integer",
  "float",
  "text",
  "enum",
  "timestamp",
  "timestamptz",
  "WAL reopen",
  "checkpoint reopen",
  "continue writing",
  "zero resources",
] as const;

export const CATALOG_INFORMATIONAL_NAMES_REACH = [
  "dropped parent keeps names",
  "native checkpoint",
  "WAL replay",
  "scalar",
  "composite",
  "plain",
  "case dot UTF8",
  "quote",
  "remains informational",
  "later child ALTER",
  "replacement parent does not retarget",
  "zero resources",
] as const;

export const CATALOG_FREEZE_TYPES_REACH = [
  "int32",
  "int64",
  "float32",
  "float64",
  "decimal",
  "text",
  "bool",
  "date",
  "time",
  "timestamp",
  "json",
  "uuid",
  "interval",
  "array",
  "enum",
  "checkpoint",
  "WAL",
  "continue DDL",
  "zero resources",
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

export const CATALOG_MIGRATE_BACKFILL_REACH = [
  "integer signed zero",
  "boolean",
  "integer",
  "float",
  "text",
  "enum",
  "timestamp",
  "timestamptz",
  "generator exactly once",
  "literal",
  "checkpoint",
  "WAL",
  "idempotent after reopen",
  "failure atomic",
  "zero resources",
] as const;

export const CATALOG_REAL_BACKFILL_REACH = [
  "ordinary",
  "overflow",
  "underflow",
  "catalog unchanged",
  "zero resources",
] as const;

export const CATALOG_DEFAULT_SOURCE_REACH = [
  "integer signed zero",
  "overridden Date methods",
  "throwing Date methods",
  "boolean",
  "integer",
  "float",
  "text",
  "enum",
  "timestamp",
  "timestamptz",
  "numeric-number",
  "numeric-string",
  "expression spelling",
  "literal JS type",
  "checkpoint",
  "WAL",
  "idempotent",
  "unrelated ALTER preserves source",
  "ALTER source kind",
  "default removal clears source",
  "signed zero",
  "empty text",
  "zero resources",
] as const;

export const CATALOG_DEFAULT_COUNTER_REACH = [
  "adopt counter",
  "remove counter",
  "float counter",
  "integer counter",
  "expression",
  "literal",
  "reopen idempotent",
  "zero resources",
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

export const CATALOG_INSPECTION_ENTRY_REACH = ["native", "stand-in"] as const;

export const CATALOG_WORK_REACH = [
  "shared DAG linear",
  "shared view operand",
  "late inspection refuses",
] as const;

export const FTS_APPEND_REACH = [
  "exact documents",
  "exact postings",
  "wide IDs",
  "raw UTF16",
  "NULL documents",
  "empty renderable",
  "charged workspace",
  "drained",
  "empty",
] as const;

export const FTS_ROW_PUBLICATION_REACH = [
  "row and FTS body",
  "protected before append",
  "NULL",
  "empty",
  "rollback",
  "savepoint",
  "multiple statements",
  "strict",
  "relaxed",
] as const;

export const FTS_PUBLICATION_FAULT_REACH = [
  "prepare fault",
  "append fault",
  "row and FTS commit",
  "no uncommitted FTS",
  "committed FTS survives",
  "orphan retirement",
] as const;

export const FTS_PUBLICATION_CANCEL_REACH = [
  "write 0",
  "write 1",
  "write 2",
  "write 3",
  "retained across close",
  "drained",
] as const;

export const FTS_PUBLICATION_PRESSURE_REACH = [
  "funded insert",
  "pressure invalidation",
  "rows preserved",
  "NULL",
  "text",
] as const;

export const FTS_STAGED_PUBLICATION_REACH = [
  "rows actually staged",
  "one publishedRows and FTS body",
  "atomic missing-delta invalidation",
  "replayed rows",
  "checkpoint",
] as const;

export const FTS_UTF8_BOM_REACH = [
  "leading",
  "interior",
  "none",
  "empty",
  "within bound",
  "exact bound",
  "over bound",
] as const;

/** Native keyed undo must invalidate, independent of executor/DML notifications. */
export const FTS_KEYED_PUBLICATION_REACH = [
  "update",
  "delete",
  "memtable",
  "durable group",
  "one row and FTS commit",
  "older snapshot",
  "checkpoint and reopen",
] as const;

/** Accepted keyed/upsert markers and history are undo-owned, never declaration-dependent. */
export const FTS_MUTATION_HISTORY_REACH = [
  "accepted",
  "no definition",
  "definition",
  "no publication",
  "upsert",
  "savepoint",
  "statement",
  "empty",
  "delete",
  "competing grant",
  "reopen",
] as const;

/** FTS has independent actual-LSN coverage; replay and conservative global roots apply once. */
export const FTS_INDEPENDENT_REPLAY_REACH = [
  "global trails FTS",
  "rows once",
  "each claim once",
  "actual LSNs",
  "repeated reopen",
  "recycle",
] as const;

/** Native FTS work must occur after the real owner ledger's exactly-once admission. */
export const FTS_OWNER_DEDUPE_REACH = [
  "in flight",
  "terminal retry",
  "replayed ledger",
  "rows once",
  "parts once",
  "checkpointed ledger",
  "later transaction untouched",
] as const;

/** Native FTS checkpoint authority cannot be replaced by row/global coverage. */
export const FTS_REPLAY_COVERAGE_REACH = [
  "FTS covered rows replay",
  "new claim",
  "missing WAL refused",
  "complete WAL",
  "global independent",
] as const;

/** A stale write adapter invalidates in the row commit, never refuses a legal row. */
export const FTS_STALE_WRITER_REACH = [
  "before install",
  "before commit",
  "during prepare",
  "late declaration",
  "tokenizer",
  "renderer",
  "scorer",
  "config",
  "workspace",
  "partial parts dominated",
  "same body",
  "rows and history survive",
] as const;

/** Keyed undo and its invalidation are neither both published early nor separated at faults. */
export const FTS_KEYED_FAULT_REACH = [
  "update",
  "delete",
  "prepare",
  "append",
  "none",
  "rows and invalidation agree",
  "orphan retirement",
] as const;

/** Statement FTS completion is bounded by current undo, independent of prior statement count. */
export const FTS_STATEMENT_BOUND_REACH = [
  "ordinary insert",
  "accepted notice",
  "prior history excluded",
  "current statement checked",
  "commit",
] as const;

/** Shared task-clock slices and abort-on-resume in the current statement's FTS undo scan. */
export const FTS_STATEMENT_CLOCK_REACH = [
  "bounded slice",
  "abort on resume",
  "finish",
  "drained",
] as const;

/** End-of-statement FTS admission observes its own signal before another holder releases credit. */
export const FTS_ADMISSION_CANCEL_REACH = [
  "native forecasts own real buffers during wait",
  "options",
  "end",
  "actual admission wait",
  "abort while credit held",
  "abort on admission resume",
  "same transaction usable",
  "no FTS preparation",
  "writer usable",
  "update",
  "delete",
  "upsert",
] as const;

/** Retiring a failed FTS forecast preserves allocated buffers plus the next simultaneous step. */
export const FTS_CREDIT_RETIREMENT_REACH = [
  "live buffer funded",
  "all ordinary credit retained",
  "overlap funded",
  "owned bytes intact",
  "idle credit returned",
  "all accounts returned",
] as const;

/** FTS staging overlays must preserve native publication retirement bookkeeping (R25). */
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

export const FTS_INLINE_MUTATION_REACH = [
  "wide commit LSN",
  "cancelled record rebound",
  "stable checkpoint prefix",
  "bounded journal pages",
  "journal growth boundary",
  "denied before entries",
  "cancel after k",
  "constant-time R9",
  "same table idempotent",
  "borrowed checkpoint fenced",
  "checkpoint reclaims",
  "funded resize",
] as const;

export const FTS_INLINE_PUBLICATION_REACH = [
  "32MiB cap",
  "128MiB cap",
  "update",
  "delete",
  "upsert",
  "definition",
  "no definition",
  "competing grant",
  "no second root publish",
  "older snapshot",
  "actual-LSN checkpoint",
  "exact reopen",
] as const;

export const FTS_INLINE_MIXED_REACH = [
  "independent coverage",
  "same-body append and keyed",
  "uncheckpointed reopen",
  "separate actual LSNs",
  "NULL append",
  "exact rows",
  "checkpoint replay",
  "all charges returned",
] as const;

export const FTS_INLINE_CODEC_REACH = [
  "registered tag",
  "wide identifiers",
  "zero table refused",
  "zero schema refused",
  "truncation refused",
  "trailing bytes refused",
] as const;

/** Stage4 review: retirement at every awaited preparation edge must dominate its row claim. */
export const FTS_AWAIT_STALE_REACH = [
  "lock resume",
  "admitted workspace",
  "every IO boundary",
  "final journal",
  "publication",
  "builder IO",
  "same row claim",
  "all touched bindings",
  "exact reopen",
] as const;

export const FTS_COMMIT_WORK_REACH = [
  "append ranges",
  "1000 ranges",
  "2000 ranges",
  "linear commit reads",
  "keyed skips payload",
  "exact rows",
  "bounded eligibility slice",
  "eligibility abort on resume",
] as const;

export const FTS_PUBLICATION_SEAL_REACH = [
  "late retirement invalidated",
  "valid claim preserved",
  "same row body",
  "replayed disposition",
  "checkpointed disposition",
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

export const FTS_CLAIM_CODEC_REACH = [
  "valid flag",
  "invalidated flag",
  "wide identity",
  "fixed final byte",
  "reserved flags refused",
  "missing flag refused",
  "development predecessor refused",
] as const;

export const OWNER_CLOCK_REACH = ["clock tick exact", "over target remains over"] as const;

export const NATIVE_CONSTRAINT_ORDER_REACH = [
  "check-null",
  "null-check",
  "error-null",
  "columns",
  "success",
  "width1",
  "width2",
  "width8",
  "complete validator",
  "native fallback",
  "vectorized success",
  "selection",
  "dense",
  "valid prefix",
  "first row",
  "reverse CHECK declarations",
  "forward CHECK declarations",
  "ASCII names",
  "UTF8 names",
] as const;

/** Actual SQL DML shares atomic row/FTS undo, WAL and reopen boundaries. */
export const MODIFY_FTS_REACH = [
  "insert",
  "updateFrom",
  "deleteUsing",
  "upsertInsert",
  "upsertUpdate",
  "nothing",
  "whereFalse",
  "commit",
  "rollback",
  "savepoint",
  "failure",
  "definition",
  "no definition",
  "coalesced insert",
  "late statement error",
  "survivor after rollback",
  "same WAL body",
  "undo accounting",
  "reopen",
  "PG and shipped",
] as const;

export const MODIFY_FTS_COALESCING_REACH = [
  "commit flag",
  "rollback flag",
  "first flag",
  "later flag",
  "ordinary append after flag",
  "one funded entry",
] as const;

export const GENERAL_MODIFY_REACH = [
  "multi-row VALUES",
  "empty producer",
  "expression update",
  "INSERT SELECT snapshot",
  "primary key update snapshot",
  "failure rollback",
  "predicate delete",
] as const;

export const MODIFY_SOURCES_REACH = [
  "UPDATE FROM duplicate matches",
  "first distinct source wins",
  "joined RETURNING",
  "DELETE USING duplicate matches",
  "delete cascade",
  "missing parent rollback",
] as const;

/** Native modification phases must retire producer credit before a writer can wait. */
export const WRITE_MERGE_RETIREMENT_REACH = [
  "queued reader",
  "dynamic working credit retired",
  "metadata while reader retained",
  "all credit returned",
] as const;

export const MODIFY_PROGRESS_REACH = [
  "first seeded history",
  "second seeded history",
  "finished merge credit retired",
  "healthy merge completion",
  "64 MiB",
  "single UPDATE no target set",
  "single DELETE no target set",
  "read grants retired",
  "20000 updated",
  "20000 deleted",
  "bounded spill workspace",
] as const;

/** Returned row versions must survive phase retirement and commit-gated delivery. */
export const MODIFY_RETURNING_REACH = [
  "snapshotted parameters",
  "inserted rows",
  "new updated rows",
  "old deleted rows",
  "empty",
  "insert select",
] as const;

/** RETURNING must not make statement execution depend on the reader or leak after cancellation. */
export const MODIFY_RETURNING_LIFECYCLE_REACH = [
  "gate insert",
  "gate update",
  "gate delete",
  "atCommit hidden",
  "atExecuted",
  "cancel gate",
  "delivery cleanup",
] as const;

/** Large returned values must spill without a second live loan or exceeding the governor. */
export const MODIFY_RETURNING_PRESSURE_REACH = [
  "funded before admission",
  "64 MiB",
  "wide input page",
  "new rows",
  "old rows",
  "repeated output value",
  "all credit returned",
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

/** testing/upsert-repeat-differential.test.ts: a key proposed twice in one ON CONFLICT statement. */
/** ON CONFLICT DO UPDATE's prefetched old row, beside a referenced key
 * (next/testing/update-prefetched-row.test.ts). */
export const UPDATE_PREFETCHED_ROW_REACH = [
  "referenced key",
  "unreferenced key",
  "accepted",
  "23505",
  "children followed",
  "several conflicting rows",
] as const;

/** next/testing/upsert-together-pglite.test.ts: where the old rows are, and how statements end. */
export const UPSERT_TOGETHER_REACH = [
  "computed together, rows in flushed groups",
  "computed together, rows in memory",
  "computed together, rows in both",
  "cut into halves",
  "two rows that fail in different ways",
  "ends with 21000",
  "ends with 22012",
  "ends with 23502",
  "ends with 23505",
  "ends with 23514",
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

export const UPSERT_REPEAT_REACH = [
  "repeat in VALUES",
  "repeat in INSERT SELECT",
  "empty table",
  "prefilled table",
  "repeated existing key",
  "repeated new key",
  "DO UPDATE",
  "DO UPDATE WHERE false",
  "DO NOTHING",
  "21000",
  "accepted",
] as const;

export const MODIFY_UPSERT_REACH = [
  "without RETURNING",
  "proposed NOT NULL before conflict",
  "composite primary target",
  "repeated unique target",
  "FK valid update",
  "FK rollback",
  "primary target",
  "unique target",
  "target permutation",
  "target order",
  "EXCLUDED",
  "WHERE true",
  "WHERE false",
  "targetless nothing",
  "targeted nothing",
  "multi-row proposals",
  "insert select",
  "null unique tuples",
  "repeated existing",
  "repeated inserted",
  "non-arbiter unique rollback",
  "arbiter assignment refused",
] as const;

export const MODIFY_INDEX_REACH = [
  "keyLookup",
  "indexRange",
  "duplicate keys",
  "text key",
  "composite key",
  "inclusive bound",
  "exclusive bound",
  "nonunique range",
  "parameter bounds",
  "rekey snapshot",
  "key delete",
  "range delete",
  "absent target",
  "null key",
  "stored segments",
  "memory segments",
] as const;

export const MODIFY_ROW_RULES_REACH = [
  "omitted follow policy",
  "insert generated",
  "update generated",
  "generated DEFAULT",
  "insert select generated",
  "excluded generated",
  "duplicate valid match",
  "generated assignment refused",
  "FK generated rekey",
  "FK generated set null",
  "CHECK rollback",
] as const;

export const ROOT_RULE_ORDER_REACH = [
  "NOT NULL before generated error",
  "CHECK before generated error",
  "constraint identity",
  "statement rollback",
] as const;

export const MODIFY_RULE_PRESSURE_REACH = [
  "funded admission",
  "wide generated insert",
  "wide generated update",
  "64 MiB",
  "spill cleanup",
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

/** Large shared-scope inputs and native repeat policy; b5c7 includes20k target witness. */
export const MODIFY_LARGE_TARGETS_REACH = [
  "120s per history",
  "coalesced row undo",
  "joined first match",
  "large upsert",
  "joined delete",
  "no native repeat Set",
  "64 MiB",
  "complete cleanup",
] as const;

/** Create/write/read borrows survive cancellation until the backend returns. */
export const MODIFY_TARGET_CANCEL_REACH = [
  "create",
  "append",
  "read",
  "borrow fenced",
  "idempotent cleanup",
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

/** Moving repeat suppression ahead of generated evaluation loses required errors. */
export const MODIFY_DUPLICATE_RULES_REACH = [
  "ignored generated error",
  "statement rollback",
  "duplicate source values",
] as const;

/** Prefix pin expiry can occur while the bounded target tracker awaits its own spill I/O. */
export const TRIGGER_PREFIX_TARGET_REACH = [
  "one-row batch",
  "suspended on final row",
  "suspended before final row",
  "expired during wait",
  "UPDATE",
  "DELETE",
  "published",
  "resident",
  "no primary effect",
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

/** Closed text sets cannot disappear when complete-row CHECK/generated validation is installed. */
export const MODIFY_CLOSED_SET_REACH = [
  "INSERT",
  "UPDATE",
  "upsert insert",
  "upsert proposed",
  "upsert assignment",
  "CHECK",
  "no CHECK",
  "generated",
  "no generated",
  "first invalid row",
  "column identity",
  "rollback",
  "NULL and UTF8 allowed",
] as const;

/** Closed-set checks share normal and exceptional generated-row validation. */
export const CLOSED_SET_REPLAY_REACH = [
  "flat",
  "dictionary",
  "constant",
  "selection",
  "all rows",
  "before later generated error",
  "single active row",
  "physical row and column",
] as const;

/** Arbitration must consume completed asynchronous reads without relying on cache admission. */
export const MODIFY_UPSERT_RESOLUTION_REACH = [
  "fresh",
  "primary",
  "unique",
  "targetless",
  "published",
  "resident",
  "completed read used",
  "bounded lookup count",
] as const;

/** Raw native SQL execution must not opt into the legacy uncharged target Set. */
export const MODIFY_TRACKING_CAPABILITY_REACH = [
  "update",
  "delete",
  "upsert",
  "RETURNING",
  "plain",
  "cached writer",
  "fresh writer",
  "raw caller refused",
  "owned SQL tracked",
] as const;

/** Oversized proposals fail with the index-path identity before arbitration encoding/copies. */
export const MODIFY_UPSERT_KEY_LIMIT_REACH = [
  "range keys",
  "nothing",
  "targetless",
  "update",
  "prefix rollback",
  "empty proposal",
  "ASCII",
  "UTF8",
  "before key encoding",
  "plain identity",
  "shipped cap PG difference",
  "bounded arity",
] as const;

/** Point arbitration fetches bound physical decode before and after publication. */
export const MODIFY_UPSERT_POINT_REACH = [
  "first physical chunk",
  "later physical chunk",
  "resident",
  "publication after capture",
  "first",
  "middle",
  "last",
  "NULL",
  "text",
  "one physical row",
] as const;

/** Action metadata cannot select a different old executor policy while its RI driver is absent. */
export const MODIFY_FK_GUARDS_REACH = [
  "update",
  "upsert",
  "delete",
  "CASCADE",
  "SET NULL",
  "SET DEFAULT",
  "RESTRICT",
  "NO ACTION",
  "informational",
  "deleteDefault",
  "follow",
  "non-key update allowed",
  "DO NOTHING allowed",
  "raw guarded",
  "owned guarded",
  "RETURNING",
  "plain",
] as const;

/** The independent IR reference must implement deferred generated rows after every assignment. */
export const MODIFY_REFERENCE_GENERATED_REACH = [
  "UPDATE",
  "SQL upsert update",
  "batch upsert update",
  "upsert insert",
  "stored and RETURNING",
  "multiple generated columns",
  "NULL",
  "non-NULL",
] as const;

export const MODIFY_INDEX_GATE_REACH = [
  "update",
  "delete",
  "insert",
  "upsert",
  "keyLookup",
  "indexRange",
  "zero SELECT limit",
  "positive SELECT limit",
  "query unset admitted",
  "query false admitted",
  "query opt-in prepared",
  "DML unset admitted",
  "DML false admitted",
  "PG and shipped rows",
  "zero spill",
  "nested join admitted",
  "nested set admitted",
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

export const MODIFY_SOURCE_ERROR_ORDER_REACH = [
  "insert",
  "nothing",
  "upsert",
  "update",
  "check",
  "null",
  "none",
  "RETURNING",
  "no RETURNING",
  "multiple input pages",
  "short prefix",
  "atomic rollback",
  "zero spill",
] as const;

export const MODIFY_RETURNING_ERROR_ORDER_REACH = [
  "CHECK binding",
  "NOT NULL without CHECK",
  "insert",
  "upsert",
  "update",
  "same batch",
  "across batches",
  "PG row order",
  "shipped batch-order difference",
  "atomic rollback",
] as const;

export const MODIFY_SOURCE_FAULT_ORDER_REACH = [
  "57014",
  "0A000",
  "XX000",
  "53200",
  "no writer continuation",
  "zero spill",
] as const;

export const MODIFY_WINDOW_ERROR_ORDER_REACH = [
  "earlier CHECK",
  "window argument error",
  "atomic rollback",
  "zero spill",
] as const;

export const MODIFY_RETURNING_SCOPE_REACH = [
  "bound native error order",
  "raw missing capability refusal",
  "zero spill",
] as const;

export const COLUMN_RULE_BINDING_REACH = [
  "CHECK refusal",
  "generated refusal",
  "minimum covers binding",
  "complete NOT NULL validator",
  "zero charge",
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

/** Internal RI writers and actual selected index/empty SQL DML retain FTS undo/WAL atomicity. */
export const MODIFY_FTS_PATHS_REACH = [
  "ri update",
  "ri delete",
  "keyLookup update",
  "keyLookup delete",
  "indexRange update",
  "indexRange delete",
  "zero update",
  "zero delete",
  "ri commit",
  "ri rollback",
  "ri savepoint",
  "keyLookup commit",
  "keyLookup rollback",
  "keyLookup savepoint",
  "indexRange commit",
  "indexRange rollback",
  "indexRange savepoint",
  "commit",
  "rollback",
  "savepoint",
  "resident",
  "stored",
  "reopen",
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

export const SNAPSHOT_RETIRE_CURRENT_REACH = [
  "sharing refused",
  "mixed claims refused",
  "cancel intact",
  "pin survives replacement",
  "exact retired inventory",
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

export const SNAPSHOT_IMPORT_BLOCKS_REACH = [
  "blocks gathered into one group",
  "a group ended by its bytes",
  "a block too large to gather",
  "small blocks after a large one",
  "deleted rows before the export",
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

export const SNAPSHOT_FTS_RETIREMENT_REACH = [
  "old FTS inventory exactly once",
  "canonical empty FTS state",
  "previous root FTS remains readable",
  "old FTS physical retirement exactly once",
  "ordinary reopen and continued write",
  "one checkpoint",
  "several checkpoints",
  "zero charges",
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

export const CORRUPT_CHECKPOINT_REACH = [
  "checkpoint consumes staged root",
  "typed corruption",
  "root and WAL unchanged",
  "reopenable",
  "charges released",
] as const;

export const CORRUPT_MERGE_REACH = [
  "inline run",
  "overflow run",
  "merge consumes damaged block",
  "partial output discarded",
  "flag bit1",
  "flag bit2",
  "flag bit3",
  "flag bit4",
  "flag bit5",
  "flag bit6",
  "flag bit7",
  "typed corruption",
  "root and WAL unchanged",
  "reopenable",
  "charges released",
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

export const STRUCTURED_EXPORT_REACH = [
  "version",
  "element tag",
  "dimensions",
  "flags",
  "element length",
  "decimal special",
  "real stored source",
  "typed query refusal",
  "typed export refusal",
  "no footer",
  "root and WAL unchanged",
  "reopenable",
  "charges released",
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

export const CORRUPT_MERGE_STRUCTURE_REACH = [
  "short block",
  "zero block count",
  "offset table bounds",
  "block byte cap",
  "offset tiling",
  "offset outside block",
  "truncated key length",
  "nonminimal key length",
  "continued key length",
  "key width cap",
  "entry bounds",
  "trailing block bytes",
  "checksums valid",
  "merge consumes damaged block",
  "partial output discarded",
  "typed corruption",
  "root and WAL unchanged",
  "reopenable",
  "charges released",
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

export const SNAPSHOT_FTS_CUT_REACH = [
  "one native preparation per configuration",
  "shared fixture fingerprint verified",
  "checkpoint target",
  "checkpoint and staged target",
  "document and term payloads",
  "every physical publication step",
  "one power loss per cut",
  "old target recovered",
  "complete replacement recovered",
  "old history and payload intact",
  "canonical empty replacement",
  "retry after interruption",
  "old FTS retirement exactly once",
  "ordinary reopen",
  "zero charges",
] as const;

/** B7 arbitrary disk-backed release inventories retain R25/R8 under fixed complete credit. */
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

/** Bounded array thresholds and same-space nested capture retain the exact release set. */
export const BOUNDED_RETIREMENT_ARRAY_REACH = [
  "array-4095",
  "array-4096",
  "array-4097",
  "array-8193",
  "mixed-source reentry",
  "bounded resident I/O saving",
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

export const FTS_RETIREMENT_PRESSURE_REACH = [
  "competitor owns ordinary credit",
  "allocated peak within prepaid window",
  "owned through publication",
  "released after settlement",
  "shared source refs",
  "unique source refs",
  "large preparation",
  "fixed native credit",
  "disk dedupe",
  "no fresh admission",
  "reopen exact rows",
  "zero charges",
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

export const ROOT_DUAL_GATE_REACH = [
  "short capability header corrupt",
  "u32 reader and writer",
  "high sequence independent",
  "borrowed manifest only",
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

export const ROOT_PUBLICATION_ORDER_REACH = [
  "batched earlier write and root atomic",
  "unbatched earlier write precedes root",
  "same extent overwrite after root",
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

export const OWNER_IDENTITY_REACH = [
  "single-word epoch",
  "multi-word epoch",
  "both checksums and zero reserved",
  "all identity fields affect authority",
  "same epoch recovery",
  "takeover advances epoch",
  "hint ties use higher epoch",
] as const;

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

/** Catalog and row checkpoints must retain positional WAL schemas across ALTER. */
export const DDL_ROW_SCHEMA_REACH = [
  "position 0",
  "position 1",
  "position 2",
  "position 3",
  "FTS publication",
  "plain publication",
  "delete before ALTER",
  "insert only",
  "stored rows",
  "resident rows",
  "empty root before rows",
  "no initial empty root",
  "reopen after publication",
  "new schema write",
  "second ALTER",
  "checkpoint and maintenance",
] as const;

/** Rejected replay schemas cannot consume ownership or prevent repaired reopen. */
export const DDL_SCHEMA_CORRUPTION_REACH = [
  "past schema",
  "future schema",
  "typed refusal",
  "charge returned",
  "repair retry",
] as const;

export const DDL_ATOMIC_SCHEMA_REACH = [
  "drop",
  "add",
  "rename",
  "replace",
  "FTS",
  "plain",
  "atomic reopened",
] as const;

export const DDL_INDEX_SCHEMA_REACH = [
  "drop",
  "add",
  "rename",
  "first",
  "middle",
  "last",
  "shared DDL LSN",
  "publication advances",
  "exact reopen",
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

export const DDL_PUBLICATION_SCHEMA_REACH = [
  "drop",
  "add",
  "rename",
  "first",
  "middle",
  "last",
  "route observed",
  "version aligned",
  "exact reopen",
] as const;

export const DDL_STAGED_ALTER_REACH = [
  "varlen",
  "fixed",
  "frozen default",
  "NULL missing",
  "first",
  "middle",
  "last",
  "FTS checkpoint",
  "plain staging checkpoint",
  "staging observed",
  "new catalog with unfolded claim",
  "exact pre-fold reopen",
  "native reads",
  "exact post-fold reopen",
] as const;

export const REPLAY_MAPPING_WORK_REACH = [
  "one table",
  "multiple tables",
  "wide",
  "narrow",
  "two physical versions",
  "unchanged schema",
  "unrelated DDL",
  "no unrelated DDL",
  "mapping reuse bound",
  "charged then released",
  "exact replay values",
  "zero retained",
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

export const NEXT_CALL_LIST_REACH = ["empty", "ordinary", "large", "exact list"] as const;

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

export const SQL_REGEX_MATCH_MODES_REACH = [
  "astral input",
  "newline input",
  "start anchor",
  "end anchor",
  "captured substring",
  "boolean match",
  "boolean rejection",
  "zero-width match",
] as const;

export const SQL_REGEX_WORK_REACH = [
  "nested repetition",
  "ambiguous alternation",
  "repeated wildcards",
  "nullable end match",
  "anchored empty cycles",
] as const;

export const SQL_REGEX_FLAGS_REACH = [
  "newline mode",
  "case-sensitive mode",
  "case-insensitive mode",
] as const;

export const SQL_REGEX_ACCEPTANCE_REACH = [
  "long literal match",
  "long literal alternative",
  "failed-start cache rollover",
] as const;

export const SQL_REGEX_GENERATED_REACH = [
  "nullable",
  "nested",
  "alternative",
  "optional",
  "sequence",
  "~",
  "~*",
  "!~",
  "!~*",
  "start anchor",
  "end anchor",
  "Unicode",
  "astral input",
  "newline input",
  "boolean true",
  "boolean false",
  "captures compared",
  "PostgreSQL captures compared",
  "unmatched capture",
  "empty match",
  "typed limit distinct from result",
] as const;

export const PROTOTYPE_RUN_LIFETIME_REACH = [
  "already cancelled",
  "cancelled in flight",
  "query error",
  "deferred cleanup",
  "microtask gap",
  "task gap",
  "next observer intact",
] as const;

export const WRITER_INVENTORY_REACH = [
  "fixed record window",
  "bounded hidden record arrays",
  "discard and exact reuse",
  "exact full and ordinal snapshots",
  "all ownership credit returned",
] as const;

export const WRITER_INVENTORY_STORAGE_REACH = ["resident ownership", "spilled ownership"] as const;

export const WRITER_OWNERSHIP_PRESSURE_REACH = [
  "bounded synchronous view",
  "exact immutable source",
  "published source drained",
  "aborted source drained",
  "all-credit competitor",
  "zero ownership",
] as const;

export const WRITER_OWNED_PRODUCERS_REACH = [
  "large single producer",
  "competing publication credit",
  "exact committed and reopened rows",
  "zero ownership",
] as const;

export const WRITER_FOREIGN_OWNER_REACH = [
  "two live owners beyond bank",
  "creator grant closes before target",
  "snapshot survives creator",
  "zero both governors",
] as const;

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

export const WRITER_RESIDENT_REACH = [
  "payload cleared before one refund",
  "resident zero journal writes",
  "crossing cut uses disk fallback",
  "resident suffix after earlier spill",
  "ordinal holes preserved",
  "input is not retirement authority",
  "creator closes after ownership transfer",
  "exact sealed receipts",
  "release fences accepted response",
  "all ownership returned",
] as const;

export const WRITER_RESIDENT_BACKING_REACH = [
  "small view with oversized backing refused",
  "no owner credit leak",
] as const;

export const WRITER_RESIDENT_DEFER_REACH = [
  "copy deferred to sliced disk route",
  "single admitted owner transferred once",
  "exact suffix after clock deferral",
  "all bytes released",
] as const;

export const WRITER_MIXED_CUT_REACH = [
  "many resident-only increasing cuts",
  "next crossing cut has bounded old overlap",
  "exact crossing suffix",
  "all mixed-cut credit returned",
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

export const PUBLIC_RESULT_PG_REACH = [
  "executor frames",
  "PG exact numeric",
  "D1 timestamp",
  "D2 bigint",
  "float32 boundary",
  "SQL array",
  "NULL result",
  "typed column metadata",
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

export const PUBLIC_WORKER_LIFETIME_REACH = ["before-init", "during-resolve", "malformed"] as const;

export const PUBLIC_CURSOR_CONCURRENCY_REACH = [
  "abort all reads settle",
  "close all reads settle",
  "two calls",
  "many calls",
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

/** Callback scopes own no persistent server, preparation or transaction-state entries. */
export const PUBLIC_SESSION_RETIRE_REACH = [
  "sequential callbacks",
  "concurrent callbacks",
  "rollback retires session",
  "commit retires session",
  "twenty or more callback rounds",
  "zero retained callback credit",
  "scoped preparations retired",
  "unprepared callbacks",
] as const;

export const PUBLIC_REENTRANT_CLOSE_REACH = [
  "body closes without waiting on itself",
  "savepoint closes without waiting on itself",
  "cursor closes without waiting on itself",
  "closed scope rejects every entry",
  "reentrant teardown drains native state",
] as const;

export const CALLBACK_LEDGER_RETIRE_REACH = [
  "single final marker",
  "concurrent final markers",
  "transaction retry refused before ACK",
  "COMMIT replay retained before ACK",
  "ACK frees callback tombstones",
  "old requests stale after ACK",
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
  "0.x binding identities unchanged",
  "dotted labels",
  "case-sensitive labels",
  "object-property labels",
  "escaped labels",
  "ambiguous name rejects",
  "prepared labels",
  "cursor labels",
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

/** 1.0 deliberately reports later row rules before statement-end UNIQUE/PK errors. */
export const MODIFY_UNIQUE_TIMING_REACH = [
  "spooled input",
  "direct input",
  "PK",
  "UNIQUE",
  "NOT NULL",
  "CHECK",
  "VALUES",
  "SELECT",
  "same page",
  "across pages",
  "published",
  "resident",
  "RETURNING",
  "no RETURNING",
  "native row-level first",
  "PG unique first",
  "shipped primary unique-first",
  "shipped secondary row-first",
  "unique-only rejected",
  "row-only rejected",
  "atomic rollback",
  "success",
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

export const NATIVE_RI_MUTATION_REACH = [
  "plain",
  "notNull",
  "check",
  "generated",
  "CASCADE",
  "SET NULL",
  "SET DEFAULT",
  "RESTRICT",
  "NO ACTION",
  "rekey",
  "delete",
  "published",
  "resident",
  "children",
  "empty",
  "valid",
  "same",
  "missing",
  "commit",
  "rollback",
  "zero ownership",
] as const;

export const NATIVE_RI_FOLLOW_REACH = [
  "informational scan",
  "indexed follow",
  "published",
  "resident",
  "swapped identities",
  "generated child",
  "zero ownership",
] as const;

export const NATIVE_RI_INCREMENTAL_UNIQUE_REACH = [
  "published",
  "resident",
  "actions 1",
  "actions 2",
  "actions 3",
  "child unique before later error",
  "old reference before later error",
  "zero ownership",
] as const;

export const NATIVE_RI_COMPOSITE_REACH = [
  "CASCADE",
  "SET NULL",
  "SET DEFAULT",
  "reversed key",
  "declared key",
  "rekey",
  "delete",
  "published",
  "resident",
  "zero ownership",
] as const;

export const NATIVE_RI_PRESSURE_REACH = [
  "prepaid native window progresses with competitor retained",
  "commit while competitor retains bytes",
  "no future merge at commit",
  "rekey",
  "delete",
  "published",
  "resident",
  "64MiB",
  "competing credit",
  "many child segments",
  "bounded files",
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

export const NATIVE_RI_LIFETIME_REACH = [
  "published",
  "resident",
  "close fence",
  "caller cancel",
  "complete child input",
  "no borrow across continuation",
  "rollback",
  "zero ownership",
] as const;

export const NATIVE_RI_GENERATED_KEY_REACH = [
  "published",
  "resident",
  "delete cascade allowed",
  "assignment refused",
  "zero ownership",
] as const;

export const NATIVE_RI_REPLACEMENT_REACH = [
  "CASCADE",
  "SET NULL",
  "SET DEFAULT",
  "rekey",
  "delete",
  "published",
  "resident",
  "replacement parent",
  "zero ownership",
] as const;

export const NATIVE_ROW_BORROW_REACH = [
  "BEFORE placeholders",
  "published",
  "resident",
  "frozen leases",
  "generated values",
  "zero ownership",
] as const;

export const NATIVE_REFERENCE_CHECKPOINT_REACH = [
  "rekey",
  "delete",
  "current transaction insert",
  "current transaction update",
  "committed version",
  "published",
  "resident",
  "zero ownership",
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

export const NATIVE_BODY_RI_REACH = [
  "CASCADE",
  "SET NULL",
  "SET DEFAULT",
  "RESTRICT",
  "NO ACTION",
  "rekey",
  "delete",
  "published",
  "resident",
  "rowset",
  "empty",
  "rollback",
  "named continuations",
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

export const NATIVE_BODY_LIFETIME_REACH = [
  "root close",
  "caller cancel",
  "published",
  "resident",
  "pending producer fence",
  "parameter lifetime",
  "rollback",
  "zero ownership",
] as const;

export const NATIVE_BODY_JOIN_REACH = [
  "DELETE USING",
  "UPDATE FROM",
  "published",
  "resident",
  "duplicate targets",
  "distinct source values",
  "accepted images only",
  "zero ownership",
  "duplicate expression error",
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

export const NATIVE_FOLLOW_GROUP_REACH = [
  "explicit CASCADE PG",
  "omitted follow shipped",
  "swap",
  "rotation",
  "nonunique completed group",
  "unique completed group",
  "child constraint identity",
  "failure before later AFTER",
  "published",
  "resident",
  "zero ownership",
  "whole group OLD before writes",
] as const;

export const NATIVE_FOLLOW_GROUP_PRESSURE_REACH = [
  "published",
  "resident",
  "rotation",
  "64MiB competing credit",
  "bounded files",
  "fixed charged metadata",
  "zero ownership",
] as const;

export const NATIVE_RI_SCHEMA_IDENTITY_REACH = [
  "drop earlier position",
  "drop later position",
  "published",
  "resident",
  "rekey",
  "delete",
  "rollback",
  "commit",
  "stable index identities",
  "add after RI",
  "ordinary reopen",
  "zero ownership",
] as const;

export const NATIVE_SELF_FOLLOW_REACH = [
  "swap",
  "rotation",
  "published",
  "resident",
  "one follow per original target",
  "shipped data",
  "zero ownership",
] as const;

export const NATIVE_BODY_FOLLOW_GROUP_REACH = [
  "swap",
  "rotation",
  "published",
  "resident",
  "23505 before user22012",
  "parent and child AFTER see complete group",
  "explicit CASCADE PG boundary",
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

export const NATIVE_COMMAND_ROOT_LIFETIME_REACH = [
  "complete end tail",
  "sealed source continuation",
  "published",
  "resident",
  "zero ownership",
] as const;

export const NATIVE_COMMAND_ROOT_FOREIGN_REACH = [
  "foreign primary refused",
  "original graph usable",
  "published",
  "resident",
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

export const FOLLOW_NESTED_AFTER_REACH = [
  "swap",
  "rotation",
  "first position",
  "middle position",
  "last position",
  "published",
  "resident",
  "group23505 before nested22012",
  "immutable nested images FIFO",
  "mid-swap RI uniqueness waits",
  "nested follow membership overlap",
  "nested explicit RI",
  "nested RI visible to next body",
  "deferred nested versions checked",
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

/** A new index, then writes that visit it, in one transaction (next/testing/index-then-write.test.ts). */
export const INDEX_THEN_WRITE_REACH = [
  "a statement that matches no row",
  "keys moved",
  "a second statement after the first",
  "child rows follow",
  "rolled back",
  "another client reads beside it",
  "at the smallest cap",
] as const;

/** Each write statement form alone at 22 to 64 MB (next/testing/write-form-pressure.test.fixture.ts). */
export const WRITE_FORM_PRESSURE_REACH = [
  "finished: update",
  "finished: update from group by",
  "finished: update from join",
  "finished: update returning",
  "finished: insert select",
  "finished: upsert of every row",
  "finished: upsert of half",
  "finished: delete",
  "finished: delete using",
  "finished: delete cascade",
  "finished: key update cascade",
  "finished: update trigger",
  "finished: insert trigger",
  "finished: delete trigger",
  "finished: after changes in its transaction",
  "finished: twice in a transaction",
  "finished: keys moved by one",
  "finished: unique key broken by the last row",
  "finished: after an index in its transaction",
  "finished: create table as",
  "finished on a table larger than the cap",
  "finished beside a parked cursor",
  "finished below 32 MB",
  "finished on memory",
  "finished on IndexedDB",
  "finished beside another connection",
  "finished beside two other connections",
  "another connection's statement finished",
  "refused with 53200",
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

/** Modification rows larger than their parameters (next/testing/modify-row-progress.test.ts). */
export const MODIFY_ROW_PROGRESS_REACH = [
  "insert",
  "update",
  "row larger than its parameter",
  "row over a MiB",
  "table column in the row",
  "wide table column in the row",
  "beside another connection's read",
  "must fit",
  "written",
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

/** ordered-aggregate-sharing-pglite.test.ts: ordered aggregates that share a sort, or cannot. */
export const ORDERED_AGGREGATE_SHARING_REACH = [
  "string_agg",
  "string_agg by row",
  "array_agg integer",
  "array_agg text",
  "json_agg",
  "jsonb_agg",
  "jsonb_object_agg, last key wins",
  "filtered",
  "distinct",
  "one group",
  "one key",
  "two keys",
  "one shared order",
  "different orders",
  "a call without an order",
] as const;

/** set-operation-types-pglite.test.ts: UNION, INTERSECT and EXCEPT over every key type. */
export const SET_OPERATION_TYPES_REACH = [
  "bool",
  "int2",
  "int4",
  "int8",
  "date",
  "time",
  "timestamp",
  "uuid",
  "text",
  "varchar",
  "numeric",
  "float8",
  "interval",
  "UNION",
  "INTERSECT",
  "EXCEPT",
  "UNION ALL",
  "INTERSECT ALL",
  "EXCEPT ALL",
  "one key",
  "two keys",
  "a chain of UNION in one aggregation",
  "correlated lateral below set operation",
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

/** Native trigger writes over values from bytes to several MiB, beside an optional competitor. */
export const NATIVE_TRIGGER_VALUE_WIDTH_REACH = [
  "small value",
  "value of a MiB or two",
  "value of several MiB",
  "competitor holds all but 1 MiB",
  "completed beside the competitor",
  "waited and was cancelled",
  "completed without pressure",
  "OLD and NEW bound",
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
  "nonmember immediate uniqueness",
  "spent budget preserved",
  "depth after completed group",
  "atomic rollback",
  "zero native charge",
] as const;

export const FOLLOW_UNIQUE_ALLOCATION_REACH = [
  "frames1",
  "frames2",
  "frames3",
  "denied before buffers",
  "granted and released once",
  "zero native charge",
] as const;

/** Follow's deferred USER AFTER state ends at the statement/savepoint, not transaction close. */
export const FOLLOW_NESTED_RECOVERY_REACH = [
  "deferred packets spilled",
  "cancel after spill",
  "failed statement inside savepoint",
  "successful deferred effects before rollback",
  "rollback to savepoint undoes successful deferred effects",
  "zero graph charge and spill files before continuation",
  "prefix and later command commit",
  "resident",
  "published",
  "zero native charge",
] as const;

export const WRITER_ABORT_STATS_REACH = [
  "stats observed mid-abort",
  "metadata await observed",
  "release batch boundary",
  "idle publish observed mid-abort",
  "fragmented builder",
  "spilled sealed inventory",
  "failed ranges remain owned",
  "partial release failure",
  "successful abort audit",
  "capture refuses aborting writer",
  "zero final charge",
] as const;

export const NATIVE_WRITE_PRESSURE_REACH = [
  "one funded root list through reopen",
  "idle row credit reclaimed",
  "competing reader owns real bytes",
  "admission after provisional settlement",
  "six 1 MiB native commits",
  "exact durable rows",
  "32 MiB peak",
  "zero final charge",
  "completed metadata workspace returned",
  "resident metadata overlaps writer step",
] as const;

export const NATIVE_WRITE_OPTIONAL_REACH = [
  "preferred size declined",
  "cheaper path exact",
  "no grant growth",
  "zero final charge",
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

/** next/testing/owner-close-generated: close and replacement histories (#93). */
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

export const LIVE_CLOSE_REACH = [
  "native captures released",
  "active decoder and replacement",
  "handle captures released",
  "client replacement released",
  "no delivery after disposal",
  "zero charges",
] as const;

export const LIVE_LIFECYCLE_REACH = [
  "full parameter backing preflight",
  "parameter copy funded before allocation",
  "parameter bytes captured privately",
  "shared parameters refused",
  "loading closes subscription",
  "loading refresh supersedes registration",
  "loading refresh transition",
  "loading reconnect transition",
  "loading owner-change transition",
  "one current client registration",
  "peer retirement during registration",
  "registration admission retirement",
  "parameter-copy retirement",
  "owner retirement",
  "runtime retirement",
  "dependency admission retirement",
  "no retired dependency links",
  "planning proof unknown",
  "dependency proof admission refused",
  "new dependency invalidation",
  "unknown proof widens globally",
  "recovered proof excludes unaffected tables",
  "refusal passed unheard",
  "refusal told once",
  "scratch oracle after commits",
  "zero charges",
] as const;

export const LIVE_ERROR_REACH = [
  "error baseline evictable",
  "diagnostic admission retirement",
  "one unacknowledged error",
  "error burst coalesced",
  "error memory bounded",
  "same-row ready recovery",
  "error ACK preserves accepted rekeys",
  "error callback rejection isolated",
  "error refresh reset",
  "error reconnect reset",
  "error owner-change reset",
  "query error",
  "admission error",
  "zero charges",
] as const;

export const LIVE_RUNTIME_REACH = [
  "async delivery rejection",
  "sync delivery rejection",
  "rejected delivery rekey continuity",
  "rejected delivery final value",
  "result cleanup fence",
  "catalog identity reset",
  "missed middle notification",
  "late registration",
  "rekey covered",
  "rekey reset",
  "rekey owner reset",
  "row identity reuse",
  "small cap",
  "subscribe",
  "unsubscribe",
  "window",
  "commit",
  "rollback",
  "reconnect",
  "owner change",
  "refresh",
  "unaffected table",
  "zero charges",
] as const;

export const LIVE_ROW_VALUE_REACH = [
  "retained previous rows",
  "composite notices",
  "Date keys",
  "Date value changes",
  "captured input",
  "invalid key refused",
  "zero charges",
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

export const LIVE_EFFECT_INTEGRATION_REACH = [
  "RI",
  "trigger body",
  "partial statement",
  "migration",
  "snapshot load",
  "zero charges",
] as const;

export const LIVE_ADMISSION_CLOSE_REACH = [
  "cohort durability",
  "begin",
  "next frame",
  "next end",
  "frame durability",
  "adoption",
  "done",
  "cleaned",
  "dependencies",
  "history",
  "copy",
  "deliver",
  "handle",
  "runtime",
  "zero charges",
] as const;

export const LIVE_BACKING_REACH = [
  "shadowed buffer",
  "shadowed capacity",
  "bytes",
  "words",
  "data",
  "buffer",
  "refused before clone",
  "whole backing charged",
  "previous row charged",
  "old diff released",
  "zero charges",
] as const;

export const LIVE_IDENTITY_REACH = [
  "reuse source",
  "reuse destination",
  "retire chain",
  "swap",
  "unrelated",
  "new identity hop",
  "new identity insert",
  "zero charges",
] as const;

export const LIVE_BINARY_VALUE_REACH = [
  "buffer",
  "bytes",
  "words",
  "data",
  "equal",
  "different",
  "grow",
  "shrink",
  "updated patch",
  "offset view",
  "private copy",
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

export const SNAPSHOT_OWNER_API_REACH = [
  "OPFS",
  "IndexedDB",
  "resident source",
  "stored source",
  "stream API",
  "array API",
  "rows and catalog",
  "fresh incarnation same client ID",
  "sequence high water",
  "old client refused",
  "write and reopen",
] as const;

export const SNAPSHOT_OWNER_FAILURE_REACH = [
  "OPFS",
  "IndexedDB",
  "stalled input cancelled",
  "unbounded return ignored",
  "quota refused",
  "corruption refused",
  "scope refused",
  "old target and source intact",
  "retry completes",
] as const;

export const SNAPSHOT_TRANSPORT_REACH = [
  "single chunk",
  "split native write",
  "all",
  "break",
  "cancel",
  "reconnect",
  "owner change",
  "failure",
  "many writes in a few chunks",
  "last gathered chunk cut to its length",
  "precharged transfer copies",
  "borrowed source never transferred",
  "held output stays valid",
] as const;

export const SNAPSHOT_OWNER_INFLIGHT_REACH = [
  "contract-only prepared cache closed",
  "concrete prepared cache closed",
  "OPFS",
  "IndexedDB",
  "writer slot blocked",
  "durable commit blocked",
  "no input before drain",
  "suspended export cancelled",
  "committed reply lost",
  "committed reply received",
  "no stale retry",
  "new session writes",
] as const;

export const SNAPSHOT_SOURCE_CONTROL_REACH = [
  "close holds control",
  "concurrent closes wait",
  "closed source refuses reads",
  "release failure",
  "release success",
] as const;

export const SNAPSHOT_OWNER_CLEANUP_REACH = [
  "OPFS",
  "IndexedDB",
  "sweep after reclaim failure",
  "host notified",
  "complete target reopens",
  "source intact",
] as const;

export const SNAPSHOT_INSTALL_REACH = [
  "same version",
  "old cache funded",
  "old cache released",
  "text",
  "int32",
  "int64",
] as const;

export const SNAPSHOT_OWNER_DRAIN_REACH = [
  "OPFS",
  "IndexedDB",
  "disconnect",
  "reconnect",
  "cancel",
  "abandon",
  "started cleanup charged",
  "import waits for cleanup",
  "release unblocks import",
  "fresh session writes",
] as const;

export const SNAPSHOT_TRANSPORT_ADMISSION_REACH = [
  "at whole cap admitted",
  "below whole cap admitted",
  "above cap refused",
  "wait retains nothing",
  "cancel pending admission",
  "release starts funded export",
  "native work precharged",
  "all credit returned",
] as const;

export const SNAPSHOT_NATIVE_ADMISSION_REACH = [
  "OPFS",
  "IndexedDB",
  "native complete group",
  "native import complete group",
  "no nested admission",
] as const;

export const SNAPSHOT_IMPORT_ADMISSION_REACH = [
  "combined oversize refuses",
  "wait holds nothing",
  "cancel wait",
  "release starts import",
  "whole cap admits",
  "all credit returned",
] as const;

export const SNAPSHOT_RETAINED_ADMISSION_REACH = [
  "source",
  "control",
  "spool",
  "typed combined refusal",
  "zero final charges",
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

/** R25: a delayed flush must match its selected catalog before it contributes ownership. */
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

export const NATIVE_WRITE_STEP_REACH = [
  "statement requires witness retirement",
  "true compound size refusal",
  "temporary pressure waits",
  "native metadata invalidates funding",
  "cancellable wait",
  "owner close cancels funding",
  "image cannot consume rule workspace",
  "whole-cap private progress",
  "ordinary capacity",
  "32 MiB",
  "64 MiB",
  "all ownership retired",
  "native footprint equals protected holdings",
  "private native metadata progresses",
  "ordinary native metadata waits",
  "optional metadata invalidates funding",
] as const;

export const NATIVE_WRITE_STEP_BORROW_REACH = [
  "unfunded headroom refusal has bounded work",
  "foreign native chunk waits",
  "cancel with borrower still live",
  "borrow release sufficient before snapshot close",
  "32 MiB",
  "64 MiB",
  "all ownership retired",
  "own locator pin is not foreign pressure",
  "foreign query pin before owner",
  "foreign query pin after owner",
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

export const MUTATION_CANCEL_REACH = [
  "cancellation awaits owner terminal",
  "cancelled input never posted",
  "options signal",
  "attached signal",
  "signal",
  "wire",
  "wire cancellation identity",
  "direct",
  "channel",
  "before-send",
  "end",
  "commit",
  "after",
  "committed",
  "rolled back",
  "RETURNING",
  "no RETURNING",
  "Error reason",
  "primitive reason",
  "zero native charge",
  "RETURNING withheld before commit",
  "listener retired",
] as const;

export const MUTATION_OUTCOMES_REACH = [
  "explicit committed replay",
  "explicit expiry",
  "RETURNING split before terminal",
  "input retained after unknown",
  "input retired after collection",
  "cancel intent resent",
  "read retains reachability error",
  "typed COMMIT",
  "SQL COMMIT",
  "prepared COMMIT",
  "explicit direct commit",
  "explicit channel commit",
  "provisional RETURNING",
  "direct",
  "channel",
  "unknown before commit",
  "unknown after commit call",
  "unknown result not decoded",
  "late cancel ignored",
  "late cancel rolls back",
  "late terminal collected",
  "never sent none",
  "expired unknown",
  "committed without result",
  "committed replay counts",
  "RETURNING",
  "no RETURNING",
  "zero native charge",
] as const;

export const MUTATION_ERRORS_REACH = [
  "direct",
  "channel",
  "owner prototype protected",
  "CHECK",
  "NOT NULL",
  "registry configuration copied",
  "Error cause",
  "DOMException cause",
  "cause depth bounded",
  "unicode cause",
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

export const NATIVE_QUERY_SOURCE_PRESSURE_REACH = [
  "published",
  "resident",
  "one row",
  "several rows",
  "compound minimum before admission",
  "exact PostgreSQL rows",
  "zero ownership",
  "indexed order",
  "plain order",
  "resident indexed order",
  "mixed source",
] as const;

export const NATIVE_INPUT_PROBE_ORDER_REACH = [
  "single complete key",
  "multiple probes",
  "composite prefix",
  "non-key insertion order",
  "zero ownership",
] as const;

export const PROJECTION_ARRAY_STEP_REACH = [
  "CASE",
  "COALESCE",
  "dense",
  "sparse",
  "exact encoding",
  "no payload allocation",
  "nondefault bounds",
  "element NULL",
] as const;

/** The shared native/page column grammar preserves representations and error boundaries. */
export const LIVE_COLUMN_CODEC_REACH = [
  "bool",
  "i32",
  "f32",
  "f64",
  "i64-safe",
  "i64-wide",
  "decimal-safe",
  "decimal-i64",
  "decimal-i128",
  "decimal-mixed",
  "text",
  "enum",
  "fixed16",
  "interval",
  "date",
  "time",
  "timestamp",
  "shared definitions",
  "nullable",
  "all valid",
  "unaligned input",
  "same encoded bytes",
  "typed malformed refusal",
] as const;

/** Native snapshot import ends the old live baseline and durable identity. */
export const LIVE_SNAPSHOT_IMPORT_REACH = [
  "OPFS",
  "IndexedDB",
  "outstanding delivery",
  "acknowledged delivery",
  "stream import",
  "array import",
  "explicit reset before consumer resumes",
  "zero old live charge",
  "reset callback isolated",
  "typed old session refusal",
  "stale handshake refused",
  "key reuse has no rekey",
  "recovered feed delivers commits",
  "zero owner charge after close",
] as const;

export const LIVE_STORE_BINDING_REACH = [
  "captured options",
  "unchanged delivery clears notices",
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
export const NATIVE_KYSELY_LIVE_REACH = [
  "plugin SQL",
  "plugin result",
  "native decoding",
  "keyed update",
  "window",
  "refresh",
  "factory disposal",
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

export const NATIVE_WRITE_SETTLEMENT_REACH = [
  "published settled",
  "aborted settled",
  "unsettled rejected",
  "owned bytes rejected",
] as const;

/** Exact signed int8 words survive every native write source and recovery boundary. */
export const BIGINT_MODIFY_REACH = [
  "delete before update",
  "update before delete",
  "one validity word",
  "multiple validity words",
  "parameters",
  "exact SQL literals",
  "insert",
  "update",
  "delete",
  "rekey",
  "non-key predicate",
  "bigint primary key",
  "integer primary key",
  "unique secondary",
  "unindexed non-key",
  "resident",
  "published",
  "reopened",
  "WAL replay",
  "published reopen",
  "int8 minimum",
  "int8 maximum",
  "unsafe positive",
  "unsafe negative",
  "adjacent wide words",
  "generated full range",
  "nullable value",
  "RETURNING",
  "without RETURNING",
  "zero charge",
] as const;

/** Caller-owned full-width outputs remain exact when a cached memory handle publishes. */
export const BIGINT_REPOINT_REACH = [
  "wide page",
  "safe page into wide output",
  "nullable",
  "all valid",
  "published memory handle",
  "zero charge",
] as const;

export const TRIGGER_ORDERING_HARNESS_REACH = [
  "UPDATE",
  "DELETE",
  "empty root",
  "row work",
  "reverse creation",
  "forward creation",
  "two body commands",
  "one body command",
  "multiple BEFORE names",
  "UTF8 names",
  "spill sized parent queue",
  "strict PG trace",
  "adapter cleanup fenced",
] as const;

export const NATIVE_TRIGGER_ORDERING_REACH = [
  ...TRIGGER_ORDERING_HARNESS_REACH,
  "resident source",
  "published source",
  "exact parent and child rows",
  "exact nested body rows",
] as const;

export const NATIVE_TRIGGER_SAVEPOINT_REACH = [
  "pre-savepoint trigger and RI effects",
  "successful body effects rolled back",
  "whole statement rollback includes RI and nested bodies",
  "late child AFTER failure",
  "late parent AFTER failure",
  "exact pre-savepoint restoration",
  "continued triggering transaction",
  "published source",
  "resident source",
  "two parent rows",
  "more parent rows",
  "exact committed rows",
  "zero native ownership",
] as const;

export const NATIVE_TRIGGER_BODIES_REACH = [
  "insert",
  "update",
  "delete",
  "BEFORE",
  "AFTER",
  "published source",
  "resident source",
  "root trigger only",
  "one further trigger level succeeds",
  "third matching level refuses and undoes all effects",
  "PG exact supported body results",
  "OLD and NEW bindings",
  "multi-value INSERT and NULL binding",
  "noncommuting ordered UPDATE bodies",
  "DELETE body",
  "zero native ownership",
] as const;

export const NATIVE_TRIGGER_ERRORS_REACH = [
  "before-input",
  "after-input",
  "before-generated",
  "after-generated",
  "check-before-next-row",
  "root-unique",
  "body-unique",
  "ri-unique",
  "ri-check",
  "child-before",
  "parent-before-child-after",
  "early-parent-after",
  "before-restrict",
  "published source",
  "resident source",
  "reverse creation",
  "forward creation",
  "exact statement undo",
  "zero native ownership",
] as const;

export const NATIVE_TRIGGER_FOLLOW_REACH = [
  "shift",
  "swap",
  "rotate",
  "self reference",
  "external child",
  "informational orphan unchanged",
  "enforced reference",
  "published",
  "resident",
  "raw PG cascade counterpart",
  "PG captured-identity reference",
  "nested tally body",
  "no further body",
  "NULL payload",
  "empty payload",
  "UTF8 payload",
  "NULL reference unchanged",
  "unchanged roots still fire",
  "exact original-target rows",
  "zero native ownership",
] as const;

export const NATIVE_TRIGGER_CANCEL_REACH = [
  "first",
  "middle",
  "last",
  "checkpoint error",
  "AbortSignal cancellation",
  "published",
  "resident",
  "empty commit after statement undo",
  "exact parent RI and nested rows",
  "prefix registrations retired",
  "zero native ownership",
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
  // #84 round 3: cancelled behind a listener that stops the caller's abort event.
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

/** Ordinary writer growth is served before an earlier foreign request its holdings block. */
export const WRITER_HOLDER_GROWTH_REACH = [
  "foreign request blocked by the writer's holdings",
  "foreign request admitted after the writer's statement",
  "update growth",
  "no growth at this size",
] as const;

/** Holder growth is served before queued new admissions; everyone eventually progresses. */
export const GOVERNOR_HOLDER_PRIORITY_REACH = [
  "holder served ahead of an earlier new admission",
  "new admission served after waiting",
  "holder with progress credit",
  "holder without progress credit",
  "new admission of almost all room",
  "holder queued inside a reclaim callout",
  "holder granted while a new admission waits",
] as const;

/** The write engine's lifetime holdings and idle spill (GOVERNOR-WAIT-POLICY, reviews 8–9). */
export const LIFETIME_HOLDINGS_REACH = [
  "secondary index",
  "deletion of memtable rows",
  "deletion of published rows",
  "unindexed published deletions",
  "deletion-only memtable",
  "table dropped",
  "table dropped under a snapshot",
  "waited for a snapshot, then settled",
  "current run readers open",
  "change feed created",
  "change feed listener removed",
  "transaction begun during idle reclaim",
  "exact after publication",
] as const;

/** A commit window funded inside a native step under pressure (writer floors steps 2-3). */
export const NATIVE_COMMIT_FUNDING_REACH = [
  "forecasts retired before the step",
  "commit funded as holder growth",
  "served ahead of an earlier admission",
  "refused above the cap",
  "earlier admission served afterwards",
] as const;

/** Memtable sizing summaries against one-row hints (write/memtable.ts valueSummary). */
export const MEMORY_SIZING_SUMMARY_REACH = [
  "several chunks",
  "updated rows",
  "deleted rows",
  "rolled back rows",
  "published chunk",
  "added column",
  "null values",
  "several varlen columns",
  "exact for one varlen column",
  "maxima kept after later writes",
  "recovered group",
] as const;

/** Trigger-body point lookups whose sizing work does not grow with the memtable. */
export const MEMORY_SIZING_WORK_REACH = [
  "100-row memtable",
  "1,000-row memtable",
  "20,000-row memtable",
  "summaries read",
  "recovered rows",
] as const;

/** Commit encoding linear in the undo log (write/stream-body.ts effects). */
export const COMMIT_EFFECTS_LINEAR_REACH = [
  "streamed commit",
  "root then body inserts",
  "root then body deletes",
  "several thousand undo entries",
] as const;

/** Native writes under the writer floors, against PostgreSQL (writer floors steps 2-3), unit lane. */
export const NATIVE_WRITE_FLOORS_REACH = [
  "native insert",
  "native update",
  "native delete",
  "wide rows",
  "published before update and delete",
  "PG exact rows",
] as const;

/** The same histories at 20,000 rows, conformance lane (MINNOW_NATIVE_WRITE_LARGE=1). */
export const NATIVE_WRITE_FLOORS_LARGE_REACH = [
  "large native insert",
  "native insert",
  "native update",
  "native delete",
  "wide rows",
  "published before update and delete",
  "PG exact rows",
] as const;

/** A native step's minimum at the capacity boundary (writer floors, review of #34). */
export const NATIVE_MINIMUM_BOUNDARY_REACH = [
  "live row allocations",
  "live commit allocations",
  "depleted forecasts",
  "fits exactly",
  "fits below the boundary",
  "refused above the boundary",
] as const;

/** A native trigger statement on an FTS-indexed table ends without waiting. */
export const NATIVE_COMMAND_FTS_END_REACH = [
  "keyed delete ended",
  "nothing deleted",
  "published source",
  "resident source",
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

/** Guarded production SQL owner: same native provider, with no fixture funding slack. */
export const NATIVE_TRIGGER_SQL_REACH = [
  "update RI",
  "delete RI",
  "BEFORE and AFTER name order",
  "published source",
  "resident source",
  "late parent failure",
  "late child failure",
  "failed SQL transaction",
  "exact savepoint recovery",
  "successful body undo",
  "transaction continues",
  "exact committed rows",
  "zero ownership",
] as const;

export const NATIVE_TRIGGER_SQL_FOLLOW_REACH = [
  "shift",
  "swap",
  "rotate",
  "self",
  "child",
  "enforced",
  "informational",
  "published",
  "resident",
  "raw PG cascade",
  "captured-identity PG",
  "nested bodies",
  "root counts",
  "exact rows",
  "zero ownership",
] as const;
export const NATIVE_TRIGGER_SQL_CANCEL_REACH = [
  "update",
  "delete",
  "published",
  "resident",
  "cancel after earlier rows",
  "no committed effects",
  "transaction continues",
  "exact PG rows",
  "zero ownership",
] as const;

export const NATIVE_TRIGGER_SQL_INSERT_REACH = [
  "empty input",
  "nonempty input",
  "NULL binding",
  "integer binding",
  "published target",
  "resident target",
  "BEFORE and AFTER bodies",
  "one further level",
  "PG and shipped exact rows",
  "root count",
  "zero ownership",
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

export const NATIVE_TRIGGER_SQL_DEPTH_REACH = [
  "root trigger only",
  "one further level",
  "third matching level rolls back",
  "BEFORE root",
  "AFTER root",
  "published",
  "resident",
  "empty source fires nothing",
  "PG and shipped accepted rows",
  "zero ownership",
] as const;

/**
 * native-trigger-ri-scope-pglite.test.ts: TRIGGER_DELETE_PARENT_CONSTRAINT_SCOPE. Every statement
 * shape, trigger placement and ON DELETE action, the read-only shapes a written table may not have,
 * and both answers.
 */
export const NATIVE_TRIGGER_RI_SCOPE_REACH = [
  "delete a referenced parent",
  "delete an unreferenced parent",
  "insert a child with its parent",
  "insert a child without its parent",
  "move a child to another parent",
  "move a child to a missing parent",
  "update a child's other column",
  "rekey a referenced parent",
  "rekey an unreferenced parent",
  "insert a keyless child with its parent",
  "insert a keyless child without its parent",
  "AFTER on the written table",
  "BEFORE on the written table",
  "a body on another table",
  "a body two levels down",
  "ON DELETE NO ACTION",
  "ON DELETE RESTRICT",
  "ON DELETE CASCADE",
  "ON DELETE SET NULL",
  "ON UPDATE NO ACTION",
  "ON UPDATE RESTRICT",
  "ON UPDATE CASCADE",
  "ON UPDATE SET NULL",
  "no grandchild",
  "grandchild NO ACTION",
  "grandchild RESTRICT",
  "a cascade reaches the grandchild",
  "a body inserts a keyless child",
  "a child written two levels down",
  "a parent written two levels down",
  "published",
  "resident",
  "serial parent read",
  "text-indexed child read",
  "PostgreSQL ran it",
  "PostgreSQL refused it 23503",
  "PostgreSQL refused it 23001",
] as const;

export const NATIVE_TRIGGER_SQL_RI_ORDER_REACH = [
  "one FK",
  "several FKs",
  "IDs cross decimal width",
  "UPDATE CASCADE",
  "DELETE CASCADE",
  "published",
  "resident",
  "user names before and after RI",
  "child BEFORE and deferred AFTER",
  "exact rows and trace",
  "zero ownership",
] as const;

/** PC2/PC4/R15.7: immutable native validation is reused only within its owner. */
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

/**
 * Late-sort sizing reads the current projection at both memory caps and page loads, for the
 * Top-N itself and for a sort or a repeating join above it.
 */
export const LATE_SORT_RESULT_REACH = [
  "wide narrow wide",
  "narrow wide narrow",
  "order by f",
  "order by g",
  "higher cap",
  "lower cap",
  "precharged pages",
  "no extra pages",
  "fewer projected columns",
  "more projected columns",
  "top-n",
  "outer sort",
  "join repeat",
  "late recipe",
] as const;

/**
 * A consumer over late Top-N is served wherever its ordinary recipe is, and at every cap above
 * one that serves it, with both the late recipe and its generic fallback run.
 */
export const LATE_SORT_CAP_REACH = [
  "in range",
  "out of range",
  "ascending",
  "descending",
  "outer sort",
  "join repeat",
  "insert outer sort",
  "insert join repeat",
  "refused below",
  "served at every cap",
  "late recipe",
  "generic recipe",
] as const;

/**
 * What still fails a flush fails the write path typed (next/testing/flush-failure-typed.test.ts):
 * an invariant wrapped, a store's own error kept, and the held rows replayed at reopen.
 */
export const FLUSH_FAILURE_TYPED_REACH = [
  "invariant typed",
  "unclassified error typed",
  "recycle's flush typed",
  "store error kept",
  "classified refusal kept",
  "reopened",
] as const;

/**
 * Maintenance waiting at its root selection while tables and indexes change
 * (next/testing/maintenance-cut-ddl.test.ts): each kind with a change to its own table and to a
 * sibling, its own table dropped, each boundary, and the abandon paths the changes force; each
 * kind with its own table or the sibling truncated, and its own table's truncate held open over
 * it and rolled back (storage generations, #88 review).
 */
export const MAINTENANCE_CUT_DDL_REACH = [
  "flush owner change",
  "flush sibling change",
  "flush owner dropped",
  "flush at before",
  "flush at after",
  "merge owner change",
  "merge sibling change",
  "merge owner dropped",
  "merge at before",
  "merge at after",
  "recycle owner change",
  "recycle sibling change",
  "recycle owner dropped",
  "recycle at before",
  "recycle at after",
  "stage owner change",
  "stage sibling change",
  "stage owner dropped",
  "stage at before",
  "stage at after",
  "flush cut declined",
  "merge abandoned",
  "merge with no output",
  "merge with no output, its index dropped",
  "merge of the dropped index",
  "stage rolled back at before",
  "stage rolled back at after",
  "power loss after a rolled-back stage",
  "flush owner truncated",
  "flush sibling truncated",
  "flush owner truncate rolled back",
  "merge owner truncated",
  "merge sibling truncated",
  "merge owner truncate rolled back",
  "recycle owner truncated",
  "recycle sibling truncated",
  "recycle owner truncate rolled back",
  "stage owner truncated",
  "stage sibling truncated",
  "stage owner truncate rolled back",
  "merge cut at a truncate's durability",
  "power loss at a truncate's durability",
  "stage rolled back, then installed under an open truncate",
  "reopened",
] as const;

/**
 * A flush admitted at one root cut and published under a lower one (rows reached a quiet table
 * with an older index build meanwhile) is retried, after a refused, cancelled or committed first
 * transaction (next/testing/refusal-flush-roots.test.ts).
 */
export const REFUSAL_FLUSH_ROOTS_REACH = [
  "past the cap",
  "cancelled",
  "committed first",
  "committed at a flush cut",
  "open at a flush cut",
  "flush cut moved",
  "every table written after a refusal",
  "written after a reopen",
] as const;

/**
 * TRUNCATE's storage swap in the write path (next/testing/truncate-storage.test.ts): each
 * transaction outcome over a truncate, the foreign-key rule, an older snapshot's rows, flushes and
 * reopens after a truncate.
 */
export const TRUNCATE_STORAGE_REACH = [
  "autocommit",
  "committed in a transaction",
  "rolled back",
  "savepoint undone",
  "foreign key refusal",
  "parent with child",
  "older snapshot keeps rows",
  "reader during an open truncate",
  "staged rows in a truncating transaction",
  "flushed",
  "reopened after a truncate",
  "power loss after a truncate",
  "index build pending elsewhere",
  "reopened with staging past the global LSN",
  "power loss with staging past the global LSN",
  "closed at the acknowledgment, a flush held",
  "a root published during that close",
  "power-loss image of the store closed at the acknowledgment",
  "reopened after a close at the acknowledgment",
  "a second commit truncated the same tables",
  "a second commit truncated other tables",
  "a younger open truncate over a committed one at the close",
  "power cut during the close",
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

/** Interrupted owner cleanup never publishes provisional catalog/FTS output. */
export const ROOT_DROP_ABORT_CRASH_REACH = [
  "provisional catalog output",
  "provisional FTS output",
  "abort entry",
  "owned extent release reached",
  "before release",
  "after release",
  "old root unchanged",
  "physical roots unchanged",
  "no persistent work after stop",
  "committed DROP and rows recovered",
  "retry and FTS history readable",
  "exact inventory and continued writes",
  "zero charges",
  "all explicit boundaries",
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

export const GROUP_AGGREGATE_NATIVE_REACH = [
  "OPFS",
  "IndexedDB",
  "real stored source",
  "pristine record",
  "old pin valid",
  "delete fallback",
  "publication and reopen",
  "R25 inventory",
  "zero charges",
  "index runs merged",
  "summary refs unchanged",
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

/** A1 optional allocations decline under real shared-governor contention. */
export const GROUP_AGGREGATE_ADMISSION_REACH = [
  "int32",
  "decimal",
  "NULL payload",
  "all valid",
  "real governor blocked optional",
  "state omitted",
  "arithmetic omitted",
  "encode omitted",
  "pending omitted",
  "ample record",
  "ordinary bytes identical",
  "ordinary values identical",
  "zero charges",
] as const;

/** R8: summary bytes stay owned until started I/O has drained. */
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

export const GROUP_AGGREGATE_NATIVE_INT_REACH = [
  ...GROUP_AGGREGATE_NATIVE_REACH,
  "continued writes",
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

export const DIRECTORY_OPENER_SETTLEMENT_REACH = [
  "success before owner work",
  "failure before owner work",
  "success after owner work",
  "failure after owner work",
  "deferred consumer",
  "original error retained",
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

export const NATIVE_WRITE_DICTIONARY_PRESSURE_REACH = [
  ...NATIVE_WRITE_OPTIONAL_REACH,
  "actual immutable input bounds",
  "complete plain workspace prepaid",
  "no dictionary retained by plain fallback",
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

export const NATIVE_RECOVERY_CREDIT_REACH = [
  "recovery read and working buffers coexist",
  "recovery competitor owns real bytes",
  "scan forecast retired before ready",
  "query admitted without completed scan credit",
  "32 MiB",
  "64 MiB",
  "exact reopened rows",
  "continued native writes",
  "zero final charge",
] as const;

export const WRITE_SINK_CAPTURE_REACH = [
  "internal capture retries",
  "sink error",
  "sink pressure",
  "no unasked sink abort",
  "accepted rows survive reopen",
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

export const WRITE_MERGE_ADMISSION_REACH = [
  "metadata owned through native merge handoff",
  "cold read under competing credit",
  "metadata retry reached",
  "no private merge during admission",
  "exact merged rows",
  "zero final charge",
  "other accounts own real buffers",
  "real global metadata wait",
] as const;

export const WRITE_COMMIT_CONTINUATION_REACH = [
  "reader retained during prefix",
  "growth during active WAL step",
  "later frame produced with prepaid credit",
  "completed metadata window retired",
  "exact strict commit and reopen",
  "zero final charge",
] as const;

export const WRITE_MAINTENANCE_CREDIT_REACH = [
  "maintenance queued behind transaction",
  "idle metadata moves before row admission",
  "writer progresses before slot release",
  "maintenance completes after rollback",
  "zero final charge",
  "completed WAL window returned",
] as const;

/** A writer's idle forecasts cannot block a fitting native SQL reader. */
export const WRITE_QUERY_RECLAIM_REACH = [
  "52 MiB",
  "56 MiB",
  "60 MiB",
  "64 MiB",
  "reader and live ownership fit together",
  "reported reader minimum",
  "larger real reader workspace",
  "initial exact rows",
  "accepted keyed mutation",
  "post-write query progressed",
  "exact updated rows",
  "continued writes after reclamation",
  "zero final charge",
  "idle explicit transaction",
  "autocommit writer",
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

export const WRITE_PINNED_BOUNDARY_REACH = [
  "waited while the reader held its pins",
  "proceeded after the pins were released",
  "crash recovery",
  "clean restart",
  "zero final charge",
] as const;

export const WRITE_OWNER_BOUNDARY_REACH = [
  "refused at the owner minimum (before construction)",
  "refusal left only the owner grant",
  "retry recovered every row",
  "exact cap reopened",
  "one byte under reopened",
  "crash recovery",
  "clean restart",
] as const;

export const WRITE_RECOVERY_HOLDINGS_REACH = [
  "crash recovery growth",
  "clean reopen growth",
  "exact rows after recovery",
  "zero final charge",
] as const;

export const WRITE_PIN_HOLDINGS_REACH = [
  "pins charged to the space",
  "owner floor unchanged by pins",
  "pins refunded on release",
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

export const WRITE_RETAINED_MERGE_ENGINE_REACH = [
  "merge readers retained at admission",
  "oversized merge refused with 53200",
  "fitting merge completes",
  "exact rows after maintenance",
  "cap 32 MiB",
  "cap 64 MiB",
  "cap 128 MiB",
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

export const WRITE_RECLAIM_PROGRESS_REACH = [
  "competitor owns real buffers",
  "zero-progress callback returns",
  "waiting admission cancelled",
  "waiting admission completed",
  "exact native rows",
  "32 MiB",
  "48 MiB",
  "64 MiB",
  "zero final charge",
] as const;

/** Queued recycling owns no slot or workspace and cannot obstruct a fitting reader. */
export const WRITE_QUEUED_READER_REACH = [
  "recycling waits behind idle transaction",
  "future workspace has no live allocation",
  "fitting reader progresses before transaction releases slot",
  "recycling completes after reader and transaction",
  "exact rows and continued writes",
  "32 MiB",
  "48 MiB",
  "64 MiB",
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

export const WRITER_DICTIONARY_FLIP_REACH = [
  "surplus refused, governor free",
  "same encoding across writes",
  "governor refused mid-chunk",
  "mixed chunk",
  "columnar sort over mixed chunk",
  "grouping certificate over mixed chunk",
  "percentile certificate over mixed chunk",
  "PG exact",
  "request arrives after growth",
  "growth refused while queued",
  "queued request admitted",
  "grown credit given back",
  "large plain values",
  "codebook entries exact",
  "abort inside plain windows",
  "one-row windows read each page once",
  "recent rows probed in batches",
  "abort on codebook read",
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

export const READ_DEMAND_COVERAGE_REACH = [
  "physical prefix is not complete chunk",
  "whole chunk covers every subinterval",
  "unused byte target not retained",
  "one-row hints cover whole source",
  "zero sizing credits",
] as const;

export const EXECUTOR_DEMAND_PUBLICATION_REACH = [
  "resident source retained before publication",
  "publication after complete admission",
  "old snapshot exact values after publication",
  "8MiB query zero final credit",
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

/** One-locator admission must retain full physical-position workspace. */
export const EXECUTOR_KEY_ORDER_DEMAND_REACH = [
  "2",
  "257",
  "2049",
  "int",
  "text",
  "numeric",
  "resident",
  "stored",
  "ASC",
  "DESC",
  "OFFSET",
  "no OFFSET",
  "PG exact",
  "independent backing",
  "released",
] as const;

/** Indexed SELECTs share complete query admission and scan-equivalent pinned visibility. */
export const QUERY_INDEX_REACH = [
  "mixed serial set inputs",
  "memory",
  "stored",
  "reopen",
  "root",
  "range root",
  "projection",
  "filter",
  "sort",
  "limit/offset",
  "ascending",
  "descending",
  "keyLookup",
  "indexRange",
  "forced scan",
  "PGlite",
  "IN duplicates",
  "nonadjacent duplicates",
  "NULL key",
  "NULL bound",
  "coerced key",
  "widening scan",
  "limit early stop",
  "text key",
  "composite point",
  "composite range",
  "composite prefix",
  "join",
  "simultaneous sources",
  "zero limit",
  "pinned concurrent writes",
  "concurrent publication",
  "reopen after writes",
  "zero charge",
] as const;

export const QUERY_INDEX_STAGED_REACH = [
  "staged native input",
  "point and range",
  "NULL and duplicates",
  "rollback",
  "commit",
  "reopen",
  "zero ownership",
] as const;

export const QUERY_INDEX_PRESSURE_REACH = [
  "serial index workspaces",
  "point",
  "range",
  "oversized absent key",
  "large IN",
  "duplicates and NULL",
  "near-limit key",
  "medium key",
  "short key",
  "stored",
  "memory",
  "no late admission",
  "protected minimum",
  "observed wait",
  "cancel",
  "grant after wait",
  "zero ownership",
] as const;

export const QUERY_INDEX_SPILL_REACH = [
  "complete minimum",
  "stored range",
  "spilled sort",
  "full payload exact",
  "ascending",
  "descending",
  "files retired",
  "zero ownership",
] as const;

export const QUERY_INDEX_NULLABLE_REACH = [
  "memory",
  "stored",
  "reopen",
  "nullable suffix",
  "declared nonnull suffix",
  "safe index",
  "scan fallback",
  "forced scan",
  "PGlite",
  "partial prefixes",
  "complete point and null argument",
  "strict residual proof",
  "IN proof",
  "IS NOT NULL proof",
  "no proof from NULL-safe or OR",
  "null first component",
  "UPDATE and DELETE targets",
  "zero ownership",
] as const;

/** Index keys serve only byte-collation predicates; others keep the executor's typed refusal. */
export const QUERY_INDEX_COLLATION_REACH = [
  "forced scan",
  "index route considered",
  "index served",
  "byte collation index",
  "matching key",
  "no matching key",
  "non-byte collation refused",
  "no COLLATE",
  "C",
  "default",
  "POSIX",
  "ucs_basic",
  "und-x-icu",
  "composite equality prefix",
  "IN list",
  "collated key side",
  "collated column side",
  "unique",
  "primary",
  "composite",
  "select",
  "update",
  "memory",
  "stored",
  "reopen",
  "zero ownership",
] as const;

export const QUERY_INDEX_COERCION_REACH = [
  "cast first",
  "cast later",
  "smallint",
  "integer",
  "success",
  "22003",
  "matching prefix",
  "no early match",
  "NULL keys",
  "LIMIT",
  "ordered result",
  "memory",
  "stored",
  "reopen",
  "PGlite",
  "forced scan",
  "index path",
  "before any key probe",
  "modify error order",
  "unchanged rows after error",
  "zero ownership",
] as const;

/** A large unordered IN input deduplicates online without an unbounded locator set. */
export const QUERY_INDEX_SEEN_REACH = [
  "sparse locator blocks",
  "bitmap in free memory",
  "bitmap spill",
  "one file",
  "NULL and repeated keys",
  "PGlite",
  "forward keys",
  "reverse keys",
  "cancel after spill",
  "fenced cleanup",
  "read after cancel",
  "zero ownership",
] as const;

/** Ordinary owner's bound TEXT must reach the star dictionary path without weakening input demand. */
export const STAR_BOUND_TEXT_REACH = [
  "explicit TEXT slot",
  "owner normalized literal",
  "PGlite exact ordered bags",
  "same native bits",
  "dictionary and proof route reached",
  "NULL binding",
  "string binding",
  "empty binding",
  "Unicode BOM binding",
  "1024-unit boundary",
  "zero final credits",
] as const;

/** Invalid parameter forms must not add optional dictionary proof reads. */
export const STAR_TEXT_DEMAND_REACH = [
  "missing",
  "NUL",
  "bool",
  "number",
  "overbound",
  "extra",
  "old binding outcome",
  "no optional proof demand",
] as const;

/** Bound TEXT keeps unsupported parameter/ancestor families generic while supporting dictionary shapes. */
export const STAR_TEXT_SCOPE_REACH = [
  "one join",
  "two joins",
  "AVG",
  "COUNT only",
  "non-TEXT parameter",
  "parameter LIMIT",
  "computed sort",
  "left join",
  "dictionary route reached",
  "exact native fallback",
  "no optional proof demand",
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

/** Sequences of wide inserts at a 32 MiB cap (next/testing/wide-insert-admission.test.ts). */
export const WIDE_INSERT_ADMISSION_REACH = [
  "written",
  "row over a MiB written",
  "wide row read back",
  "wide table read back",
  "wide table read refused",
  "refused before waiting",
  "written after a refusal",
  "three or more statements",
] as const;

/** servableBeside beside a writer holding the turn (next/testing/servable-beside-writer.test.ts). */
export const SERVABLE_BESIDE_WRITER_REACH = [
  "live memtable rows",
  "wide live rows",
  "frozen rows under a held flush",
  "table dropped",
  "table dropped under a snapshot",
  "served exactly",
  "one more byte refused",
  "refused once the writer settled",
  "uncovered keyed-mutation records",
  "an earlier write's metadata in the transaction",
  "checkIntegrity before the statement",
  "a wait nothing running frees refused",
  "a wait refused beside queued readers",
  "a wait only pinned records block refused transient",
  "served beside pinned records",
  "served once an outside holder released",
  "served once running work finished",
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

/** Keyed UPDATEs of wide values (next/testing/keyed-update-sizing.test.ts). */
export const KEYED_UPDATE_SIZING_REACH = [
  "written",
  "refused typed",
  "table holds wide values",
  "update over 2 MiB",
  "key by parameter",
  "key by literal",
] as const;

/** Multi-row writes beside another connection's read (next/testing/multi-row-beside-read.test.ts). */
export const MULTI_ROW_BESIDE_READ_REACH = [
  "beside a held read",
  "waited for the read",
  "written at once",
  "two-row memtables",
] as const;

/** Casts to text against their input-size bounds (next/testing/expression-bound-census.test.ts). */
export const EXPRESSION_BOUND_CENSUS_REACH = [
  "numeric below one",
  "numeric with a whole part",
  "negative numeric",
  "scale above precision",
] as const;

/**
 * A write step's hold to its last append (next/write/step-hold.test.ts, R* PR 3a): a step that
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
  // #89 r2 review P1, P2-1, P2-2.
  "a step whose relief flushed committed rows",
  "a flush whose metadata outgrew the writer's idle credit beside a step",
  "a step's rollback pin funded from its hold",
  // #89 r3 review P2-1, P2-2.
  "a request queued before the step",
  "a step's pin funded with no idle metadata",
  "a step's pins beside a snapshot of the old state",
  "a pin moved after the step appended rows",
  // #89 r4 review: a flush still running when the step began (H7's shape), and an R that held
  // for good while the step waited.
  "a step beside a flush still running when it began",
  "a request that held for good while the step waited",
] as const;

/**
 * The writer's own growth queued in the governor while credit is freed on its own commit or merge
 * account (next/write/credits-queued-growth.test.ts, OWN_CREDIT_HOLD_AND_WAIT): that idle credit
 * funds it, or the governor serves it first, exactly one of the two.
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
 * (next/write/step-hold.test.ts, #89 r6 review P2-2): the rolled-back step's admission resumes
 * after the next one began, and must take nothing from it.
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

/**
 * The holder-grants property (next/memory/holder-grants-generated.test.ts, #71 r7 review): three
 * owners, three to five statement holders sharing or not their outer statement's grant, identity
 * pins and a withdrawal, checked against an exact FIFO oracle.
 */
export const HOLDER_GRANTS_REACH = [
  "a statement grant two queued holders keep",
  "a shared grant kept after a holder keeping it is withdrawn or served",
  "a holder's pin in another owner's space",
  "the FIFO order finishes after a withdrawal",
  // #71 r8 review P2: one grant in two roles counts once.
  "the outer statement's grant in an owner's accounts while a statement keeps it",
  "a holder returns none of a grant another holder keeps",
  "the waiting statement's own grant in an owner's accounts",
  // #71 r11 review: a figure the owner places by account (`retainedIn`) is exact there.
  "a figure placed by account over a grant kept elsewhere, exact",
] as const;

/**
 * The production fallback for an owner that does not place its figure
 * (next/memory/owner-placement-production.test.ts, #71 r12 review P3): test builds refuse such an
 * owner (`OwnerPlacementRequiredError`), so this runs with that check off.
 */
export const OWNER_FIGURE_FALLBACK_REACH = [
  "an unplaced figure lying in the kept grant, counted beside it (early)",
  "an unplaced figure lying outside the kept grant, exact",
  "a request above the fallback bound refused 53200",
  "a request within the fallback bound served",
] as const;

/**
 * The serving-order property (next/memory/serving-orders-generated.test.ts, #71 r6 review): two
 * queued holders and two waiting statements over a writer account whose pins are sets of
 * regions, checked against an exact FIFO oracle.
 */
export const SERVING_ORDER_REACH = [
  "the FIFO order finishes",
  "the FIFO order finishes beside two owners",
  "the FIFO order finishes with one region in both pins",
  "a holder's pin retired at its service, the owner's work queued",
  "a holder's sole pin retired at its service, its owner freed",
  "pins reported as figures, exactly",
  "the FIFO order does not finish",
  "a statement refused",
  // #77 r3 review: the exhaustive tier-respecting oracle.
  "an R* order finishes where FIFO's does not",
  // #71 r10 review P1 3: the writer lists a statement's own account; its figure lies elsewhere.
  "the writer lists a waiting statement's own account",
  "a statement whose own account the writer lists, refused",
] as const;

/**
 * GOVERNOR-WAIT-POLICY point 5 over the governor's real holder queue
 * (next/memory/servable-queue-generated.test.ts): the step's four outcomes, and the queue shapes
 * #71's review found unreached by synthetic work records.
 */
export const SERVABLE_QUEUE_REACH = [
  "served at once",
  "served after release",
  "refused at once",
  "refused after a cancel",
  "simultaneous writer growth",
  "mixed capacity classes",
  "loan held beside queued growth",
  "shared account named twice",
  "cancel before the decision",
  "cancel during a drain",
  "statement without the turn beside queued growth",
  "loan on a lent grant",
  "owner keeps floors",
  "refusal confirmed by an unbounded replay",
  // #71 r3: what the owner's one figure leaves out, and a holder naming nothing.
  "lifetime holding inside the owner's account",
  "statement's pin inside the owner's account",
  "a queued holder naming nothing",
  "refused behind a holder naming nothing",
  // #77 r3: a loose figure pin counts beside its owner's figure.
  "a loose figure pin counted beside its owner, early",
  // #71 r5: a queued holder of every kind a holder may report by (memory/holder-reports.test-support.ts).
  "a queued holder reporting owner work",
  "a queued holder reporting held grants and a lent owner",
  "a queued holder reporting kept bytes",
  "a queued holder reporting permanent only",
  "a queued holder reporting nameless",
  // #71 r5 X1: a statement holder's pin inside the owner's account, beside the owner's queued work.
  "a statement holder's pin inside the owner beside its queued work",
  // #71 r6 P1: an import's reopen keeping its funding through its wait, at the fit boundary.
  "a reopen holder keeping its caller's grant at the boundary",
] as const;

/**
 * Knots among three waiting statements (next/memory/knot-generated.test.ts): who is refused,
 * and who waits behind a knot without being part of it.
 */
export const KNOT_REACH = [
  "three waiters",
  "a member alone unservable",
  "a knot of two",
  "knot formed by a pin change",
  "bystander of a lower tier",
  "bystander waiting on a member's credit",
  "waiter cancelled",
  "all served after the releases",
  // #77 r2: four waiters, and maintenance queued beside a knot.
  "four waiters",
  "maintenance queued beside a knot",
  // #77 r3 review finding 5: pins by identity over shared regions, the overlap changing after
  // queueing (every pin's own size kept).
  "knot formed by a change in pin overlap",
  // Spillable grants of the waiting statements, asked by themselves or behind maintenance.
  "a waiter spills",
  "a waiter spills behind maintenance",
] as const;

/**
 * Bounded fairness in the R* order (next/memory/rstar-fairness-generated.test.ts, #77 r3 review
 * findings 3 and 4): sessions issuing steps beside a new admission and a large session request.
 */
export const RSTAR_FAIRNESS_REACH = [
  "a pin every session keeps",
  "pins that lie in the writer",
  "a writer with lifetime holdings",
  "a writer with a progress loan",
  "a grant both the writer and its session name",
  "the admissions head goes first",
  "a large session request goes first",
] as const;

/** The same order beside an open write transaction. */
export const RSTAR_WRITER_FAIRNESS_REACH = [
  "passed often while the transaction was open",
  "a figure that names all the writer holds",
  "a figure that names little of what the writer holds",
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
  // #77 review: a third waiter, a cancellation, running writer work, writers beside a holding
  // request (served there since R* PR 3a: a step keeps the rows it was admitted; the turnstile
  // with a holding request is held in memory/rstar-ordering.test.ts).
  "C waits beside B",
  "C served",
  "B cancelled",
  "flush running during A's step",
  "writers beside a waiting B",
  "writers served beside a waiting B",
  // #77 r3 review P1: a log recycle between the writers' turns ends its turn as a writer's does.
  "a log recycle between writer turns beside B",
] as const;

/** testing/rollback-at-await.test.ts: a rollback lands at an await of each write step. */
export const ROLLBACK_AT_AWAIT_REACH = [
  "insert rolled back at an await",
  "update key rolled back at an await",
  "update value rolled back at an await",
  "delete rolled back at an await",
  "cascade rolled back at an await",
  "create index rolled back at an await",
  "transaction rolled back at an await",
  "statement rolled back at an await",
  "a write refused after its rollback",
  "insert rolled back at a one-key take's probe read",
  "update statement rolled back at its row read",
  "delete statement rolled back at its row read",
  "the transaction committed after a statement rollback",
] as const;

/** next/testing/staged-cancel-generated.test.ts: what a spilled transaction's statements met. */
export const STAGED_CANCEL_REACH = [
  "a statement was cancelled",
  "cancelled while a stage was being written",
  "a statement ran through refused growths",
  "ROLLBACK TO after a stage",
  "a staged transaction committed",
  "a staged transaction rolled back",
  "reopened",
] as const;

/** next/'s prefix minus, casts and trailing-point constants against PostgreSQL, per statement
 * context (next/testing/minus-and-point-pglite.test.ts). */
export const NEXT_MINUS_POINT_REACH = [
  "column operand",
  "window operand",
  "untyped operand",
  "constant operand",
  "trailing point",
  "cast before minus",
  "select context",
  "beside a window",
  "subquery context",
  "cte context",
  "parameter context",
  "refused 42725",
  "overflow 22003",
  "smallint kept",
  "real kept",
  "numeric result",
] as const;

/**
 * Relations and columns named like what the parser makes (next/testing/relation-names-pglite.test.ts,
 * DUAL_SENTINEL_TABLE_NAME): each told from what the parser made by structure, never by name.
 */
export const NEXT_RELATION_NAMES_REACH = [
  "a relation named like the no-FROM source, read",
  "a relation named like the no-FROM source, written",
  "a statement with no FROM beside a relation named like its source",
  "a grouped read of a relation named like a parser source",
  "a grouped read of a relation named (dual), its column unqualified and plainly spelled",
  "a view over a relation named like a parser source",
  "a VALUES list whose types differ",
  "a VALUES list with a query tail",
  "a set operation of blocks with no FROM whose types differ",
  "VALUES lists in a set operation whose types differ",
  "a name that resolves to nothing, beside a relation named (dual)",
  "an odd column name, read",
] as const;

export const NEXT_NAME_ROLE_REACH = [
  "table, FROM and no FROM beside it",
  "table, correlated scalar",
  "table, FOR UPDATE under READ ONLY",
  "table, recursive step, DROP with a dependent view",
  "view, a recursive CTE beside it",
  "CTE, recursive step",
  "view, no FROM beside it, DROP with a dependent view",
  "view, window and ORDER BY beside it",
  "derived alias, FROM and GROUP BY",
  "table alias, window",
  "column, GROUP BY and window",
  "output alias, ORDER BY",
  "output alias, window",
  "window name, window",
  "view, DROP with a dependent view",
  "qualifier and column, correlated subquery",
  "column, a derived table with a repeated output name",
  "qualifier and column, a derived table over a join's wildcard",
] as const;

/** Schema-DSL names that would equal a name the engine mints (#109 r2 gate): each refused. */
export const NEXT_SCHEMA_NAME_REACH = [
  "table name",
  "column name",
  "a stored view's source binding",
  "a SQL table spelled like that binding without NUL",
  "a constraint name",
  "a column a migration adds",
  "a foreign key a migration adds",
] as const;

/** Whether a NUL-free statement of the same shape ran before a literal holding NUL (#109 r2 gate). */
export const NEXT_NUL_LITERAL_REACH = [
  "without a NUL-free statement of the same shape first",
  "after a statement of the same shape",
] as const;

/**
 * Escape strings and parameter text against PostgreSQL, by what each history's literal held and
 * where it was used (next/testing/escape-strings-pglite.test.ts). A refusal is credited only when
 * one kind of fault was drawn and PostgreSQL refused with that fault's code; a context only when
 * its literal was accepted, so the stored text was parsed again.
 */
export const NEXT_ESCAPE_STRING_REACH = [
  "octal bytes forming UTF-8, accepted",
  "hex bytes forming UTF-8, accepted",
  "a truncated or broken UTF-8 sequence in byte escapes, refused 22021",
  "an overlong two-byte form (C0, C1) in byte escapes, refused 22021",
  "an overlong three-byte form (E0 80-9F) in byte escapes, refused 22021",
  "a surrogate's UTF-8 form (ED A0-BF) in byte escapes, refused 22021",
  "an overlong four-byte form (F0 80-8F) in byte escapes, refused 22021",
  "UTF-8 past U+10FFFF (F4 90-BF) in byte escapes, refused 22021",
  "a lead byte past F4 in byte escapes, refused 22021",
  "a zero byte escape, refused 22021",
  "an octal escape past \\377, low byte kept",
  "a \\u escape, accepted",
  "a \\U escape, accepted",
  "a surrogate pair, accepted",
  "a lone surrogate, refused 42601",
  "a zero or out-of-range code point, refused 42601",
  "a short \\u or \\U escape, refused 22025",
  "a U& escape, accepted",
  "a U& string with UESCAPE, accepted",
  "a malformed U& escape, refused 42601",
  "an invalid UESCAPE character, refused 42601",
  "escapes mixed with plain text, accepted",
  "an E string continued across a newline, accepted",
  "a U& string continued across a newline, accepted",
  "a plain string continued across a newline, accepted",
  "a character's bytes split by a continuation, accepted",
  "a U& escape split by a continuation, accepted",
  "two strings without a newline between them, refused 42601",
  "two strings separated by a block comment, refused 42601",
  "a continued UESCAPE operand, accepted",
  "a zero byte in a parameter, refused 22021",
  "in an INSERT",
  "in a literal DEFAULT",
  "in an expression DEFAULT",
  "in a CHECK",
  "in a generated column",
  "in a view body",
  "in a trigger body",
  "a U& string with UESCAPE ending a trigger body, accepted",
] as const;

/** next/write/mark-table.test.ts (#70 round 12 review: deletion marks in explicitly sized tables). */
export const MARK_TABLE_REACH = [
  "a mark restamped",
  "a resize refused",
  "a quoted batch",
  // #70 round 13 review (P2): a batch beside the tombstones of a partial prune.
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

/** next/write/ordered-entries.test.ts (#70 round 9 review: leaves in shared slabs). */
export const ORDERED_SLABS_REACH = [
  "leaves in slabs",
  "more than one slab",
  "a split",
  "a slab freed",
  "a freed slab's place reused",
  // #70 round 10 review: a refused slab leaves the order valid, and the add succeeds after.
  "a refused slab retried",
  // #70 round 11 review, P3: each kind of allocation refused alone (the slab's credit came from
  // any refusal); the list after a granted slab, which gives the slab back.
  "a refused leaf list retried",
  "a refused directory retried",
] as const;

/** write/live-refusal-retry.test.ts (#70 round 10 review: a refused slab poisoned the next INSERT). */
export const LIVE_REFUSAL_RETRY_REACH = [
  "committed",
  "an ordered leaf refused",
  "past the cap",
  "every table written after a refusal",
] as const;

/** next/testing/replay-admission.test-support.ts: crash tails replayed through the native open, each
 * seed's reach counted over its drawn histories alone (pinned examples assert none). */
export const REPLAY_ADMISSION_REACH = [
  "multi-row tail",
  "large value tail",
  // #70 round 11 review (P1): several wide values in one multi-row step.
  "large values in one step tail",
  "multi-step commit tail",
  "delete-only tail",
  "index backfill tail",
  "staged rollback gap tail",
  "huge value tail",
  "row after a full memtable",
  "replay waited",
  "opened beside a temporary holder",
  "opened beside a queued admission",
  "refused 53200",
  "refusal is a lower bound",
  "cancelled mid-wait",
  "crashed mid-wait",
  "every committed row after",
  "the admitted owner reads every committed row",
  "opened at the exact fit",
  "refusal within the exact peak",
  // #70 round 4: an index build composed with later rows, its backfill filling an empty memtable
  // past its byte limit before the rows land in it, and every replay step held to its charge.
  "index build then rows tail",
  "every step within its charge",
  // #70 round 5: index tails over duplicate and identical values, a backfill of wide rows (its
  // reads refused by the chunk reader), a committed staged transaction, composite narrow keys
  // with duplicates and NULLs, and the row account allocating nothing outside a step.
  "duplicate index values",
  "identical index values",
  // INDEX_BACKFILL_EXISTING_KEY_RECHARGE: an index tail whose backfill chunks after the first
  // only repeat the keys it stored, and that with a key arena past 1 MiB (its doubling, priced
  // for keys it already holds, was past the step law).
  "backfill chunk repeating stored keys",
  "backfill chunk repeating a stored key arena past 1 MiB",
  "wide rows index backfill",
  "staged commit tail",
  "composite narrow keys",
  "duplicate keys",
  "null keys",
  // #70 round 9: text keys with 0x00 bytes, escaped by the key encoding.
  "keys with 0x00 bytes",
  "refused read retried",
  // #70 round 6: tails with ALTER and index builds on the new columns, and deletes of rows that
  // share wide index keys.
  "alter tail",
  "shared-key deletes tail",
  // #70 round 7: the allocation oracle (every byte admitted, steps charged 0 and read attempts
  // included).
  "nothing unadmitted",
  "a step charged 0",
  "a read attempt",
  "opened at the exact fit beside a queued admission",
  "one-row groups index backfill",
  "small groups index backfill",
  "index backfill past the row floor",
  "stored deletions under a tail index",
  // #70 round 8: a holder that leaves on a timer, and the kitchen-sink tail.
  "a timed holder left while the open ran",
  "opened beside a timed holder",
  "kitchen tail",
  "heap within the governor's holdings",
  "an index build's heap independent of its groups",
  "heap sampled near the end",
  "a step charged its bound",
  "a step charged exactly",
  // #70 round 9 review: an index build over a wide table's rows in memory, and the heap sampled
  // inside read attempts.
  "index over a wide memtable",
  "one of 32 columns indexed",
  "heap sampled inside reads",
  // #70 round 10 review: one DELETE commit over one to eight indexes, sampled at decode.
  "delete × index count tail",
  // #70 round 11 review (P1): durable rows deleted with no index (only the marks grow).
  "delete with no index tail",
  "a heap sample at a decoder's return",
  // #70 round 12 review (P1): deletion marks replayed into memtables and partly deleted durable
  // groups, each table just past a growth point; a nullable text step at an arena growth point.
  "memtable deletes tail",
  "memtables deleted just past half",
  "partly deleted durable groups tail",
  "groups deleted just past half",
  "mixed-validity text tail",
  "NULL before a value past an arena growth point",
  // #70 round 13 review (P1a, P1b): a multipart transaction cut inside by a power loss, or whole;
  // BIGINT columns stored safe, widened or with NULLs, their count apart from the rows.
  "torn multipart tail",
  "torn past half its frames",
  "torn prefix past half its smallest cap",
  "whole multipart transaction tail",
  "torn tail opens where its committed state opens",
  "safe bigint columns tail",
  "widened bigint columns tail",
  "nullable bigint columns tail",
  "a thousand bigint columns",
  "safe numeric columns tail",
  "nullable numeric columns tail",
  "numeric coefficients past 2^53",
  "numeric coefficients in 128-bit limbs",
  "a numeric special after a widened coefficient",
  "interval columns tail",
  "widened interval columns tail",
] as const;

/** #70 round 16: the replay step shapes the coarse bound (write/step-charge.ts `coarseLiveBound`)
 * is checked over (write/step-charge-coarse.test.ts). */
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
  // #70 round 16 review: decimal tiers and specials, intervals, index IDs past 32 bits, the
  // step's real key entries, and a step that crosses into a new chunk.
  "numeric coefficients past 2^53 input",
  "numeric limbs input",
  "numeric special input",
  "numeric special after limbs",
  "interval input",
  "index id past 2^31",
  "key entries added",
  "crosses into a new chunk",
  "first NULL in the old chunk while crossing",
  // #70 round 17 gate, P3-2.
  "first index invalid, a later one valid",
] as const;

/** #70 round 17 gate, P2: a replayed step that fills a chunk and opens the next
 * (next/write/step-charge-coarse.test.ts, "a step that crosses into a new chunk"). */
export const REPLAY_CROSSING_ARENA_REACH = [
  "crosses into a new chunk",
  "old arena resizes",
  "new arena past 64 KiB",
  "both arenas grow",
  "NULL input",
  "INT columns beside the varlen one",
  // #70 round 18 gate.
  "a new chunk's INT arrays past 64 KiB beside a resize",
] as const;

/** REPLAY_LIVE_COLUMNS_SUMMED: a replayed step's text columns filled one after another in the
 * live chunk (next/write/step-charge-coarse.test.ts). */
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

/** REPLAY_DUP_TEXT_INDEX_SLACK: a replayed step's keys put after its rows, one index after another
 * (next/write/step-charge-coarse.test.ts). */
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
  // #124 review P1-1: composite keys NULL in one column only, and a tuple with a NULL beside text
  // past the batch target, after held keys (replay must not encode it).
  "a composite key NULL in one column only",
  "a NULL tuple past the batch target beside a held key",
] as const;

/** #124 r3 gate P3-1: replay's slot reuse checked against a fresh encode
 * (next/write/key-lookup-reuse.test.ts). */
export const REPLAY_SLOT_REUSE_REACH = [
  "a step finds held keys",
  "a step priced twice",
  "a held key's repeat before a later held key",
  "a step past the record's rows",
  "a put of fewer rows than were priced",
  "a put skipped, its record left",
  "two indexes over the same columns",
] as const;

/** #70 round 16: concurrent schedules of a replay against competing admissions, coarse against
 * precise (testing/replay-coarse-schedule.test.ts). */
export const REPLAY_COARSE_SCHEDULE_REACH = [
  "coarse step",
  "precise step",
  "admission queued during replay",
  "admission served during replay",
  "replay waited",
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
  "a re-key capture taken",
  "a re-key reservation refused, the rows reset",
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
 * `localClone` against `structuredClone` (next/owner/local-clone.test.ts): an own `"__proto__"`
 * key must stay an own property of the copy, whether it holds a primitive or an object (plain
 * assignment would drop the one and set the copy's prototype to the other).
 */
export const LOCAL_CLONE_REACH = [
  "own __proto__ key holding a primitive",
  "own __proto__ key holding an object",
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

/** Lowering CSE hoists only pure, unconditional repeated subexpressions and preserves SQL errors. */
export const LOWERING_CSE_REACH = [
  "hoisted subexpression",
  "project CSE",
  "filter CSE",
  "aggregate CSE",
  "nested CSE",
  "mixed unconditional and conditional",
  "conditional-only guarded",
  "volatile unhoisted",
] as const;

/**
 * Uniqueness/FD aggregate pushdown, dead aggregate pruning, and semi/anti/mark DISTINCT
 * elimination (next/lower/aggregate-pushdown.ts, next/testing/s3-planner-rewrites.test.ts).
 */
export const PLANNER_REWRITES_REACH = [
  "single-level aggregate pushdown",
  "multi-level FD aggregate pushdown",
  "dead aggregate pruned",
  "semi/anti/mark distinct eliminated",
  "null and unmatched FK preserved",
  "float total overflows without a partner",
  "non-unique RHS guarded",
  "non-FD grouped RHS guarded",
  "filtered RHS guarded",
  "throwing unmatched expr guarded",
  "non-canonical computed FD guarded",
  "not-in duplicates and nulls",
  "empty left or right",
] as const;

/**
 * Errors of rows that a later operator drops (next/testing/dropped-row-errors-pglite.test.ts).
 * Every history has rows without a partner that make each expression and aggregate raise. These
 * count, and so does a statement form, only where the statement still has a result; the two
 * "raised" states are statements that PostgreSQL refuses.
 */
export const DROPPED_ROW_ERRORS_REACH = [
  "stored rows",
  "buffered rows",
  "columns without NULL",
  "columns that take NULL",
  "raised for a kept row",
  "raised for a dropped row",
  // What a row without a partner would raise.
  "integer division",
  "integer remainder",
  "numeric division",
  "float division",
  "integer overflow",
  "bigint overflow",
  "float overflow",
  "text to integer",
  "text to date",
  "float to integer",
  "date range",
  "square root",
  "text position",
  "guarded division",
  "coalesced division",
  "division beside COALESCE",
  "division by a subquery's value",
  "field that a date does not have",
  "float sum",
  "float average",
  "real sum",
  "distinct float sum",
  "float deviation",
  "float variance",
  "filtered float sum",
  "ordered float sum",
  "sum of a computed float",
  "sum of a division",
  "minimum of a cast",
  "text of a division",
  "JSON object with a computed key",
  "JSON of a division",
  // Where the statement computes it.
  "derived table",
  "derived table, build side",
  "derived table on the nullable side",
  "derived table below two joins",
  "derived table with a filter above",
  "derived table, aggregated above",
  "derived table, grouped by it",
  "condition on both sides",
  "CTE read once",
  "unread column on the nullable side",
  "unread column below two joins",
  "unread column beside a window",
  "unread column of UNION ALL",
  "unread window functions",
  "select list of EXISTS",
  "select list of EXISTS with OFFSET",
  "join condition",
  "select list",
  "group key",
  "order key",
  "DISTINCT above the join",
  "scalar subquery",
  "scalar subquery of one row",
  "scalar subquery with COALESCE",
  "condition of a scalar subquery",
  "FILTER of a scalar subquery",
  "EXISTS in a scalar subquery",
  "EXISTS that reads two outer rows",
  "LATERAL",
  "LEFT JOIN LATERAL",
  "LATERAL with GROUP BY",
  "LATERAL with HAVING",
  "LATERAL with DISTINCT",
  "condition of an unread LATERAL",
  "HAVING of an unread LATERAL",
  "LATERAL ordered by it, with LIMIT",
  "LATERAL ordered by it twice, with LIMIT",
  "aggregate grouped by the partner",
  "aggregate grouped by both sides",
  "aggregate grouped by an attribute",
  "aggregate with HAVING",
  "aggregate with a semi join",
  "aggregate with an outer join",
  "aggregate in a scalar subquery",
  "aggregate in a condition",
  "aggregate in a strict condition",
  "aggregate in LATERAL",
  "aggregate in the HAVING of LATERAL",
  "aggregate in the select list of EXISTS",
  "aggregate unread, in a derived table with GROUP BY",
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

/**
 * Range joins against PostgreSQL (next/testing/range-join-pglite.test.ts): the join kinds, the
 * shapes of a condition the sorted index reads differently, and the values that order specially.
 */
export const RANGE_JOIN_SQL_REACH = [
  "inner",
  "left",
  "right",
  "exists",
  "not exists",
  "count per row",
  "one bound",
  "both bounds on one value",
  "bounds on two values",
  "equality too",
  "another condition",
  "a condition that fails beside NULL",
  "computed build side",
  "computed probe side",
  "index built",
  "exact runs",
  "narrowed runs",
  "matches",
  "no match for a row",
  "integer",
  "bigint past 2^53",
  "double with NaN and infinity",
  "numeric",
  "numeric past 15 digits",
  "date",
  "timestamptz with infinity",
] as const;

/**
 * Nearest rows against PostgreSQL (next/testing/range-join-pglite.test.ts): the consumers that need
 * only the ends of a range join's runs, and the joins that kept only those.
 */
export const NEAREST_ROWS_REACH = [
  "scalar",
  "min",
  "max",
  "min and max",
  "row_number",
  "rank",
  "row_number by another value first",
  "by group",
  "by the other side's group",
  "row_number after the shared key",
  "row_number per joined key",
  "ASC",
  "DESC",
  "another condition",
  "ends kept",
  "ends kept per key",
  "ends kept without a key",
  "ends kept on a left join",
  "ends kept after the shared key",
  "ends kept per joined key",
  "several rows kept",
  "ties",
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
 * Either-or joins in UPDATE … FROM and DELETE … USING against PostgreSQL
 * (next/testing/either-join-pglite.test.ts).
 */
export const EITHER_JOIN_MODIFY_REACH = [
  "update from",
  "delete using",
  "index built",
  "empty input",
  "NULL operand",
  "pair of several arms",
  "wide values",
  "small memory cap",
  "error SQLSTATE",
  "cancellation",
] as const;

/**
 * Either-or joins against PostgreSQL (next/testing/either-join-pglite.test.ts): how the OR is
 * written, where it stands, and the types its arms compare.
 */
export const EITHER_JOIN_SQL_REACH = [
  "inner",
  "left",
  "right",
  "exists",
  "not exists",
  "count per row",
  "two arms",
  "three arms",
  "another condition in an arm",
  "another condition beside the OR",
  "equality beside the OR",
  "computed operand",
  "one column in two arms",
  "a condition that can fail",
  "index built",
  "a pair of several arms",
  "no match for a row",
  "matches",
  "integer",
  "bigint past 2^53",
  "double with NaN and -0",
  "numeric of several scales",
  "text",
  "date",
  "uuid",
  "boolean",
] as const;

/**
 * LATERAL subqueries correlated by more than equalities, against PostgreSQL
 * (next/testing/lateral-range-pglite.test.ts): the subquery's shape, the join that holds it, how
 * it reads the outer row, and the outer rows themselves.
 */
export const LATERAL_RANGE_REACH = [
  "limit",
  "limit with offset",
  "group by",
  "group by with having",
  "aggregate",
  "aggregate with having",
  "distinct",
  "distinct on",
  "union",
  "union all",
  "limit inside an aggregate",
  "window function",
  "joined sources",
  "value of the outer row",
  "LEFT JOIN",
  "CROSS JOIN",
  "comma",
  "JOIN with a condition",
  "LEFT JOIN with a condition",
  "range",
  "range and equality",
  "inequality",
  "computed bound",
  "either of two",
  "outer condition alone",
  "outer join below",
  "outer subquery",
  "computed outer columns",
  "outer filter",
  "a second LATERAL reading the first",
  "a LATERAL aggregate after a comma",
  "a plain LATERAL after a comma",
  "an equality LATERAL after a comma",
  "a LATERAL aggregate reading the first",
  "the other LATERAL first",
  "rows",
  "no inner row for an outer row",
  "equal outer rows",
  "equal outer values written differently",
  "nearest rows only",
] as const;

/**
 * Filter pushdown against PostgreSQL (next/testing/filter-pushdown-pglite.test.ts): the derived
 * rows a condition is put over, how they are used, and the operators it moved below.
 */
export const FILTER_PUSHDOWN_REACH = [
  "window",
  "two windows",
  "aggregate",
  "ungrouped aggregate",
  "grouping sets",
  "distinct",
  "distinct on",
  "set operation",
  "limit",
  "unsorted limit",
  "window over a join",
  "outer join of filtered rows",
  "alone",
  "inner join",
  "null-safe join",
  "left join",
  "right join",
  "full join",
  "exists",
  "not exists",
  "in",
  "not in",
  "no such row",
  "lateral",
  "per row",
  "rows",
  "below a window",
  "below an aggregate",
  "below a set operation",
  "index read",
] as const;

/**
 * A page of parents with correlated values (next/testing/page-first-pglite.test.ts): what the outer
 * order and the page bounds look like, which values each parent carries, and which routes the
 * restricted inner side took.
 */
export const PAGE_FIRST_REACH = [
  "limit without order",
  "order with ties and null keys",
  "with ties",
  "offset",
  "offset past the end",
  "limit 0",
  "bounds as parameters",
  "null key matched by a null-safe equality",
  "duplicate parent keys",
  "correlated by an inequality",
  "several values",
  "nested values",
  "lateral",
  "left join on a unique key",
  "exists",
  "a returned row's subquery has two rows",
  "only a skipped row's subquery has two rows",
  "a parent's expression raises",
  "no parent's expression raises",
  "a filter on the value under the page",
  "a join with several matches under the page",
  "an inner join under the page",
  "ordered by the value",
  "filtered by the value",
  "window above",
  "aggregate above",
  "distinct above",
  "a page's keys reached a scan",
  "a page's keys reached an index",
  "more keys than a slot holds",
] as const;

/** Pages over joins that repeat or drop rows (next/testing/page-joins-pglite.test.ts). */
export const PAGE_JOINS_REACH = [
  "several matches",
  "a lateral limit",
  "a lateral limit that drops",
  "an inner join",
  "two inner joins",
  "a filter between two joins",
  "a filter over both sides",
  "a joined table's filter",
  "a residual condition",
  "ordered by the joined side last",
  "ordered by the other side",
  "ties of the outer rows",
  "with ties",
  "limit without order",
  "bounds as parameters",
  "a limit of null",
  "offset",
  "fewer rows than the page",
  "a small cap",
  "the outer rows were cut",
  "tried and kept",
  "tried and too few",
  "tried and every outer row read",
] as const;

/** The first rows of each key, read from an index's ends (next/testing/key-ends-pglite.test.ts). */
export const KEY_ENDS_REACH = [
  "left lateral",
  "cross lateral",
  "scalar",
  "ranked",
  "distinct on",
  "extreme",
  "one key",
  "ascending",
  "descending",
  "many keys",
  "several rows of a key",
  "ties read on",
  "sort keys in both directions",
  "another index has the order",
  "a condition on the key",
  "bounded within a key",
  "offset",
  "no rows",
  "a condition drops some rows of a key",
  "a sort key the index lacks",
  "rows the index lacks",
] as const;

/**
 * Pages read in index order (next/testing/ordered-page-pglite.test.ts): what was ordered and
 * bounded, how pages ended, and why the index did not give one.
 */
export const ORDERED_PAGE_REACH = [
  "rows",
  "left join",
  "scalar",
  "extreme",
  "both extremes",
  "counted",
  "parameters",
  "i",
  "n",
  "b",
  "f",
  "d",
  "t",
  "s",
  "ascending",
  "descending",
  "bounded: <",
  "bounded: >=",
  "bounded: both",
  "bounded: row",
  "bounded: or",
  "bounded: null",
  "bounded: subquery",
  "another condition: most",
  "another condition: few",
  "another condition: none",
  "another condition: not null",
  "another condition: subquery",
  "another condition: text",
  "another condition: json",
  "a condition with an operator of its own",
  "within one value of another column",
  "offset",
  "ties past the page",
  "ties in no order",
  "the range ended first",
  "no rows",
  "read on for more rows",
  "nulls the index does not hold come first",
  "rows the index lacks were needed",
  "gave up",
  "gave up after testing rows",
] as const;

/**
 * Pages read in one index's order where the conditions are another's, which holds many of the
 * table's rows (next/testing/ordered-page-pglite.test.ts).
 */
export const PAGE_INSTEAD_REACH = [
  "one value",
  "values",
  "any of an array",
  "any of a parameter",
  "range",
  "prefix and values",
  "few rows: the index's own",
  "another condition",
  "rows",
  "counted",
  "left join",
  "ascending",
  "descending",
  "offset",
  "ties past the page",
  "ties in no order",
  "the range ended first",
  "nulls",
  "gave up",
] as const;

/** Index reads without the columns only their own condition used (narrow-reads-pglite.test.ts). */
export const NARROW_READ_REACH = [
  "counted: none",
  "counted: at once",
  "counted: in a second read",
  "counted: in several steps",
  "counted as rows of no columns",
  "counted several values",
  "read what is left of the columns",
  "scanned: one value",
  "scanned: values",
  "scanned: many values",
  "scanned: any of an array",
  "scanned: range",
  "scanned: prefix and range",
  "scanned: >=",
  "scanned: >",
  "scanned: <",
  "scanned: <=",
  "index: a",
  "index: b",
  "index: b, a",
  "index: s",
  "index: id",
  "keys from parameters",
  "keys from the statement",
  "condition: null",
  "condition: one value",
  "condition: values",
  "condition: many values",
  "condition: any of an array",
  "condition: range",
  "condition: prefix and range",
  "beside: none",
  "beside: same column",
  "beside: other column",
] as const;

/** next/testing/bool-int-cast-pglite.test.ts. */
export const BOOL_INT_CAST_REACH = [
  "small",
  "last_null",
  "last_value",
  "select",
  "sum",
  "filter",
  "group",
  "round trip",
] as const;

/** next/testing/typed-constants-pglite.test.ts: type names, shapes and outcomes. */
export const TYPED_CONSTANTS_REACH = [
  "TIMESTAMPTZ",
  "TIMESTAMP WITH TIME ZONE",
  "TIMESTAMP(6) WITH TIME ZONE",
  "TIMESTAMP WITHOUT TIME ZONE",
  "TIMESTAMP",
  "DATE",
  "TIME",
  "TIME WITHOUT TIME ZONE",
  "INTERVAL",
  "UUID",
  "JSONB",
  "JSON",
  "NUMERIC",
  "DECIMAL",
  "NUMERIC(6,1)",
  "BOOLEAN",
  "bool",
  "INTEGER",
  "int",
  "INT4",
  "SMALLINT",
  "BIGINT",
  "int8",
  "DOUBLE PRECISION",
  "FLOAT8",
  "REAL",
  "FLOAT(10)",
  "TEXT",
  "VARCHAR",
  "VARCHAR(2)",
  "CHARACTER VARYING(2)",
  "CHARACTER VARYING",
  "mood",
  '"mood"',
  "nosuchtype",
  "select",
  "text",
  "case",
  "comparison",
  "argument",
  "postfix",
  "a value",
  "22P02",
  "22003",
  "22007",
  "22008",
  "42704",
] as const;

/** next/testing/json-rows-pglite.test.ts: each function's outcomes, and how its rows were read. */
export const JSON_ROWS_REACH = [
  ...["array_elements", "array_elements_text", "each", "each_text", "object_keys"].flatMap((name) =>
    ["json", "jsonb"].flatMap((type) => [
      `${type}_${name} rows`,
      `${type}_${name} no rows`,
      `${type}_${name} 22023`,
    ]),
  ),
  "constant",
  "parameter",
  "lateral",
  "left",
  "on",
  "chain",
  "group",
  "limit",
  "count",
  "derived",
  "subquery",
  "after a join",
  "ordinality",
  "column names",
  "left without a match",
] as const;

/**
 * next/testing/predicate-precedence-pglite.test.ts: each written form in a predicate PostgreSQL
 * accepts, in one it refuses, and the statements the predicates stand in.
 */
export const PREDICATE_PRECEDENCE_REACH = [
  ...[
    "compare",
    "is",
    "distinct",
    "postfix",
    "in",
    "between",
    "any",
    "like",
    "arithmetic",
    "concat",
    "not",
    "and",
    "or",
    "row",
  ].map((form) => `${form} accepted`),
  ...["compare", "distinct", "between", "like"].map((form) => `${form} refused`),
  "select",
  "where",
  "case",
  "join",
] as const;

/** next/testing/window-interval-pglite.test.ts: each key, direction and spelling of an offset. */
export const WINDOW_INTERVAL_REACH = [
  ...["d", "ts", "tz", "t"].flatMap((column) =>
    ["PRECEDING", "FOLLOWING"].flatMap((kind) => [`${column} ${kind}`, `${column} ${kind} DESC`]),
  ),
  "INTERVAL '$'",
  "'$'",
  "'$'::interval",
  "CAST('$' AS INTERVAL)",
  "months",
  "infinite offset",
  "exclude",
  "partitioned",
  "22008",
  "22013",
  "42P20",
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

/** next/testing/collation-pglite.test.ts: where a derived collation is used, and its refusals. */
export const COLLATION_REACH = [
  ...["value", "filter", "group", "aggregate", "mode", "string", "window", "order", "union"],
  ...["key", "distinct"],
  ...["upper", "lower", "initcap", "stored", "inlined"],
  ...["42P21", "42P22"],
] as const;

/** next/testing/row-count-pglite.test.ts: each clause with each constant it takes, and refusals. */
export const ROW_COUNT_REACH = [
  ...["LIMIT", "FETCH", "TIES", "OFFSET"].flatMap((clause) =>
    [
      ...(clause === "TIES" ? [] : ["NULL"]),
      ...["0", "1", "2", "5", "+3", "0.4", "0.5", "1.5", "2.5", "1e1", "100001"],
      ...["250000000", "9223372036854775807", "-0", "-0.4"],
    ].map((count) => `${clause} ${count}`),
  ),
  ...["LIMIT ALL", "LIMIT $1", "FETCH $1", "OFFSET $2", "OFFSET first", "TIES $1"],
  ...["2201W", "2201X", "22003"],
] as const;

/** next/testing/aggregate-order-pglite.test.ts: each aggregate over each kind of input. */
export const AGGREGATE_ORDER_REACH = [
  ...["sum", "avg", "min", "max", "count", "stddev", "var_pop"].flatMap((fn) =>
    ["f", "r", "n", "i", "b"].map((column) => `${fn} ${column}`),
  ),
  ...["min t", "max t", "count t", "bool_and q", "every q", "bool_or q"],
  ...["distinct", "filter", "grouped", "two aggregates"],
  // A failing key, a variance out of range, an unknown column, a nested aggregate, a window call.
  ...["22012", "22003", "42703", "42803", "0A000"],
] as const;

/** next/testing/aggregate-order-pglite.test.ts: COLLATE in the ORDER BY of a collecting aggregate. */
export const AGGREGATE_COLLATION_REACH = [
  ...["string_agg", "array_agg", "json_agg", "jsonb_agg", "json_object_agg"],
  ...["C", "POSIX", "ucs_basic", "und-x-icu"],
  ...["written", "column's", "distinct", "grouped"],
] as const;

/** next/testing/aggregate-order-pglite.test.ts: FILTER on percentile_cont, percentile_disc, mode. */
export const ORDERED_SET_FILTER_REACH = [
  ...["percentile_cont", "percentile_disc", "mode", "grouped"],
  ...["id % 2 = 0", "i > 0", "i <> 0", "n IS NOT NULL", "f = 1", "id < 0", "true", "NULL"],
  "EXISTS (SELECT 1)",
  ...["22012", "42883", "42804", "42803", "42P20", "0A000", "42804 before OVER"],
] as const;

/** next/testing/interval-arithmetic-pglite.test.ts: each operator, its refusals and its operands. */
export const INTERVAL_ARITHMETIC_REACH = [
  ...["+", "-", "* double", "* integer", "* numeric", "/ double", "/ integer", "/ numeric"].flatMap(
    (form) => [`${form} value`, `${form} null`, `${form} 22008`],
  ),
  "negate value",
  "negate null",
  "negate 22008",
  "number first value",
  "number first null",
  "number first 22008",
  "/ double 22012",
  "/ integer 22012",
  "/ numeric 22012",
  "date and time value",
  "date and time null",
  "infinite",
  "table",
] as const;

/**
 * next/testing/array-functions-pglite.test.ts: each function with a value and with NULL,
 * array_position over every element type, and the refusals.
 */
export const ARRAY_FUNCTIONS_REACH = [
  ...["array_length", "array_ndims", "array_lower", "array_upper", "cardinality", "at"].flatMap(
    (form) => [`${form} value`, `${form} null`],
  ),
  ...["i", "t", "m", "f", "r", "v", "d", "z", "u", "b", "g"].flatMap((column) => [
    `position ${column} value`,
    `position ${column} null`,
  ]),
  "position start",
  "position mixed types",
  "position 0A000",
  "position 22004",
  "row",
  "table",
  "filter",
] as const;

/** next/testing/jsonb-functions-pglite.test.ts: each form's outcomes, and how its row was read. */
export const JSONB_FUNCTIONS_REACH = [
  ...["@>", "<@", "?", "?|", "?&", "||", "typeof"].flatMap((form) => [
    `${form} value`,
    `${form} null`,
  ]),
  ...[
    "#>",
    "#>>",
    "- key",
    "- position",
    "- keys",
    "jsonb_set",
    "jsonb_set at an end",
    "array_length",
  ].flatMap((form) => [`${form} value`, `${form} null`]),
  ...["- key", "- position", "- keys", "jsonb_set", "jsonb_set at an end", "array_length"].map(
    (form) => `${form} 22023`,
  ),
  "jsonb_set 22004",
  "jsonb_set 22P02",
  "row",
  "table",
  "filter",
  "text",
  "case",
] as const;

/** next/testing/structural-equality-pglite.test.ts: each form, over JSONB and each element type. */
export const STRUCTURAL_EQUALITY_REACH = [
  ...[
    ...["=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM", "in list"],
    ...["in subquery", "exists", "join", "group", "distinct", "distinct on", "count distinct"],
    ...["set operation", "nullif", "case", "extremum", "row", "order", "window"],
  ].flatMap((form) => [`${form} jsonb`, `${form} array`]),
  ...["i", "g", "t", "m", "f", "r", "v", "z", "u", "b"].flatMap((element) =>
    ["=", "in list", "join", "group"].map((form) => `${form} ${element}`),
  ),
  "refused 42883",
] as const;

/** Lookups of many keys in an index (next/testing/in-list-pglite.test.ts). */
export const IN_KEYS_REACH = [
  ...["rows", "count", "limit", "update"].map((shape) => `${shape}: a key twice`),
  ...["rows", "count", "limit"].flatMap((shape) =>
    ["id", "v", "w"].map((column) => `${shape} of ${column}: from the index`),
  ),
  ...["rows", "count", "limit"].map((shape) => `${shape}: rows of keys gathered`),
  "rows: by a scan after all",
  "update: by a scan after all",
] as const;

/** `IN` lists against PostgreSQL (next/testing/in-list-pglite.test.ts), by the list's length. */
export const IN_LIST_REACH = ["short", "long"].flatMap((length) =>
  [
    ...["where", "output", "or", "values", "parameters"],
    ...["i", "b", "f", "d", "w", "s", "u", "a", "t"],
    ...["NULL listed", "NOT IN", "some rows"],
  ].map((state) => `${length}: ${state}`),
);

/**
 * Subqueries a statement names several times (next/testing/shared-rows-pglite.test.ts): how they
 * are written, what their uses do, which rows were kept for all uses, and how the keeping ended.
 */
export const SHARED_ROWS_REACH = [
  "a CTE",
  "a view",
  "subqueries",
  "scalar subqueries",
  "compared with its own average",
  "joined with itself",
  "set operation",
  "one use narrowed",
  "a use per row",
  "stops early",
  "a CTE over the CTE",
  "correlated",
  "groups kept",
  "grouping sets kept",
  "distinct rows kept",
  "repeated keys kept",
  "repeated distinct keys kept",
  "windows kept",
  "growing values",
  "an error",
  "refused part way",
  "given back between uses",
  "stops and resumes",
] as const;

/** next/testing/subquery-forms-pglite.test.ts: a subquery's form, its test and its place, with rows. */
export const SUBQUERY_FORMS_REACH = [
  ...[
    ...["select", "values", "table", "with", "with recursive", "union", "union all", "intersect"],
    ...["except", "several set operations", "set operation in parentheses", "nested subquery"],
    ...["order by and limit over the whole", "aggregate", "join"],
  ].map((form) => `form: ${form}`),
  ...["in", "not in", "row in", "any", "all", "exists", "not exists", "scalar", "array"].map(
    (test) => `test: ${test}`,
  ),
  "test: array_agg of an ordered source",
  ...[
    ...["where", "select list", "case", "having", "order by", "join on", "lateral"],
    ...["left join lateral", "aggregate argument", "update", "delete", "insert", "view"],
    "two levels",
  ].map((place) => `place: ${place}`),
  "two in one condition",
  "correlated",
  "parameters",
  "more than one row",
  "floats beside bigints",
  "a bigint joined to a float",
  "an outer column without its table",
] as const;

/** next/testing/subquery-forms-pglite.test.ts: live queries whose rows a write to a table changed. */
export const SUBQUERY_FORMS_LIVE_REACH = [
  "changed by INSERT",
  "changed by UPDATE",
  "changed by DELETE",
] as const;

/** next/testing/plain-input.test.ts: constants accepted by their text, and others. */
export const PLAIN_INPUT_REACH = [
  ...["date", "time", "timestamp", "timestamptz", "float8", "real", "varchar"].map(
    (name) => `${name}: accepted`,
  ),
  ...["malformed", "numeric: accepted", "numeric: too large"],
] as const;

/** next/testing/name-scopes-pglite.test.ts: the names of statements that gave rows. */
export const NAME_SCOPES_REACH = [
  ...["query", "view", "create table as", "insert", "update", "delete"].map(
    (place) => `place: ${place}`,
  ),
  ...["exists", "in", "scalar subquery", "lateral", "join", "with", "read a CTE"],
  ...["set operation", "window", "aggregate", "group by", "group by an output name"],
  ...["distinct", "distinct on", "limited", "order by an output name", "parameters"],
  ...["distinct over an outer column's name", "group by an outer column's name"],
  ...["an alias in upper case", "an alias with a dot", "an alias list"],
  "a list of the first columns",
  ...["outputs that differ by case", "an outer column", "an outer column without its source"],
] as const;

/** next/testing/name-scopes-pglite.test.ts: longer FROM lists, and writes with other sources. */
export const NAME_SCOPES_WIDE_REACH = [
  ...["query", "update", "delete", "update from", "delete using", "merge"].map(
    (place) => `place: ${place}`,
  ),
  "an alias that an earlier ON reads of an outer query",
  "full join",
  "a series named like an outer column",
  "a column list beside the target",
  "a list of the first columns",
  "distinct over an outer column's name",
  "group by an outer column's name",
  "RETURNING * with sources",
  "RETURNING a column of a source",
] as const;

/** next/testing/name-scopes-pglite.test.ts: live queries whose rows a write to a table changed. */
export const NAME_SCOPES_LIVE_REACH = [
  "changed by INSERT",
  "changed by UPDATE",
  "changed by DELETE",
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

/** next/testing/volatile-cte-pglite.test.ts: volatile CTEs, their uses, and how their rows went. */
export const VOLATILE_CTE_REACH = [
  "a table",
  "one row",
  "no rows",
  "groups",
  "a set operation",
  "a recursion",
  "random numbers",
  "random uuids",
  "joined with itself",
  "scalar subqueries",
  "IN and EXISTS",
  "set operations",
  "a CTE over the CTE",
  "a recursion over the CTE",
  "one use in a recursion",
  "LATERAL",
  "a subquery per row",
  "groups of the rows",
  "one use",
  "one use a row, many times",
  "not read",
  "a query",
  "a derived table",
  "INSERT",
  "WITH before INSERT",
  "UPDATE",
  "DELETE",
  "MERGE",
  "CREATE TABLE AS",
  "MATERIALIZED",
  "NOT MATERIALIZED",
  "kept in memory",
  "read from scratch pages",
  "past a small cap",
  "no room for a statement",
  "stops and resumes",
] as const;

/** What a statement that numbers rows while it holds much memory is (`sequence-memory-pglite`). */
export const SEQUENCE_MEMORY_REACH = [
  "a sort",
  "a join",
  "groups",
  "a window",
  "a volatile CTE",
  "a recursion",
  "INSERT with a serial key",
  "INSERT RETURNING",
  "UPDATE",
  "CREATE TABLE AS",
  "two statements at once",
  "a cap below 48 MiB",
  "a cap of 48 MiB or more",
  "memory held for good beside it",
  "a log recycle",
  "the writer's idle memory was given away",
  "no room for a statement",
  "completes",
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

/** Staging writes after CREATE INDEX in the same transaction (`staged-create-index.test.ts`). */
export const STAGED_CREATE_INDEX_REACH = [
  "staged after createIndex",
  "staged index runs readable in-tx",
  "committed and folded with new index",
  "replayed after commit crash with new index",
  "rolled back staged createIndex",
  "crashed before commit dropped unclaimed new-index staging",
  "savepoint rollback truncated staged after createIndex",
  "savepoint rollback across createIndex dropped staging",
  "pre-index inserts kept before createIndex while post-index staged",
  "dropped newly created index after staging",
  "reopened staged createIndex deleted and updated across group and staged boundary",
  "reopened spilled createIndex build dropped empty live memtable before build carrier",
  "reopened staged createIndex passed checkIntegrity after immediate writes",
  "replayed insert past rowless carrier after rolled-back staging",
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

/** Recovery after refused large statements, failed commit relief, and flush-loop exit (`refusal-recovery.test.ts`). */
export const REFUSAL_RECOVERY_REACH = [
  "refused delete rolled back created live memtable",
  "refused cascade delete answered subsequent reads and writes",
  "idle reclaim dropped empty live memtable",
  "failed commit relief released writer turn",
  "flush loop error exit woke begin waiter",
  "merge loop error in reclaimable cleared mergeLoop and woke waiter",
  "oversized live memtable froze and avoided expression fallback",
] as const;

/** next/testing/lateral-range-pglite.test.ts: chained LATERALs (1..6) of mixed kinds and join types. */
export const LATERAL_CHAIN_REACH = [
  "chain of 1",
  "chain of 2",
  "chain of 3",
  "chain of 4",
  "chain of 5",
  "chain of 6",
  "range limit step",
  "eq limit step",
  "eq agg step",
  "range agg step",
  "spelling step",
  "LEFT JOIN",
  "CROSS JOIN",
  "LEFT JOIN with condition",
  "outer filter",
  "rows",
  "empty chain result",
] as const;

/** next/testing/lateral-range-pglite.test.ts: DML, error-guarding WHERE, unused derived columns, recursion, and JSONB through shared LATERAL prefixes. */
export const LATERAL_PREFIX_GUARD_REACH = [
  "UPDATE FROM with LATERAL",
  "DELETE USING with LATERAL",
  "INSERT SELECT with LATERAL",
  "WHERE guards failing join ON",
  "unused failing derived column",
  "WITH RECURSIVE with chained LATERAL",
  "JSONB column through shared prefix",
  "single LATERAL keeps unshared plan",
] as const;

/** next/testing/lateral-range-pglite.test.ts: unqualified, USING/NATURAL, wildcard, ordinal, alias, derived, FULL JOIN, and fallible WHERE forms on chained LATERALs (R2, R5). */
export const LATERAL_UNQUALIFIED_REACH = [
  "unqualified select",
  "unqualified where",
  "unqualified group by",
  "unqualified in subquery",
  "derived table wrapper",
  "using join",
  "natural join",
  "wildcard",
  "ordinal order by",
  "output alias",
  "full join guard",
  "fallible where guard",
] as const;

/** next/testing/lateral-range-pglite.test.ts: EXISTS beside chained LATERALs, empty-group aggregate chaining, alias-shadowing, nested refs, and quoted-alias sharing (P1-2, P1-4, P2-2, P3b). */
export const LATERAL_EXISTS_AGG_REACH = [
  "exists in select",
  "exists in where",
  "not exists in where",
  "exists in or",
  "exists in case",
  "exists in order by",
  "comma lateral with exists",
  "empty count(*) chained",
  "empty count(x) chained",
  "empty count(distinct x) chained",
  "empty coalesce(sum,0) chained",
  "empty aggregate expr chained",
  "empty aggregate 3-step chain",
  "order by alias shadows column",
  "nested subquery unqualified outer ref",
  "3-step quoted alias window under 128MB",
] as const;

/** next/testing/lateral-range-pglite.test.ts: rewrite-on vs rewrite-off parity, positional prefix sharing, and fallback recovery (A, B2). */
export const LATERAL_REWRITE_FALLBACK_REACH = [
  "rewrites on vs off lateral chain",
  "rewrites on vs off exists",
  "rewrites on vs off scalar subquery",
  "rewrites on vs off error sqlstate",
  "duplicate derived columns shared",
  "ambiguous duplicate column rejected",
  "fallback recovers from rewrite refusal",
  "fast chain zero fallbacks",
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

/** UNIQUE columns of tables with no PRIMARY KEY (`keyless-unique-pglite`). */
export const KEYLESS_UNIQUE_REACH = [
  "nullable",
  "NOT NULL",
  "column constraint",
  "table constraint",
  "two UNIQUE columns",
  "composite UNIQUE",
  "several NULLs stored",
  "NULL refused by NOT NULL",
  "duplicate refused",
  "conflict updated",
  "conflict skipped",
  "set to NULL",
  "set from NULL",
  "NULL rows deleted",
  "flushed and compacted",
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
  "a strict close does not wait",
  "close() said that rows may be lost",
  "closed while the next owner starts",
  "close() waited until the rows were stored",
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

/** next/testing/json-suspend-pglite.test.ts: forced-yield row-expression suspension parity. */
export const JSON_SUSPEND_REACH = [
  "forced yield every 1",
  "forced yield every 2",
  "forced yield every 3",
  "filter suspension with downstream data error",
  "project suspension with downstream data error",
  "INSERT SELECT aborted by downstream error under LIMIT",
  "init-plan retry with downstream error",
  "sequence retry with downstream error",
  "LIMIT before error row succeeds",
  "LIMIT past error row fails",
  "volatile random in WHERE before JSON",
  "volatile random in WHERE between JSONs",
  "volatile random in CASE with two JSON branches",
  "volatile gen_random_uuid with JSON",
  "volatile nextval with JSON",
  "concurrent suspending queries",
  "aborted suspending query",
] as const;

/** next/testing/ordered-page-pglite.test.ts: residual match rates, gaps, and budget limits (S2/S10). */
export const ORDERED_PAGE_RESIDUAL_REACH = [
  "match rate 0%",
  "match rate 1%",
  "match rate 5%",
  "match rate 10%",
  "match rate 20%",
  "match rate 50%",
  "clustered gap before match",
  "scattered matches",
  "json residual",
  "scalar residual",
  "page succeeded",
  "gave up early",
] as const;

/** next/testing/page-first-pglite.test.ts: skew, match rates, LIMIT, and fallback paths (S7/S10). */
export const PAGE_FIRST_SKEW_REACH = [
  "even keys",
  "skewed keys",
  "rate 0.3%",
  "rate 2%",
  "rate 10%",
  "rate 50%",
  "small limit",
  "large limit",
  "with stats",
  "without stats",
  "fallback range used",
  "fell through to scan",
] as const;

/** next/testing/page-first-pglite.test.ts: grant refusals on prefixed & skewed fallbackRange (P1-1/P1-3). */
export const PAGE_FIRST_REFUSAL_REACH = [
  "prefixed array keyLookup",
  "single-column array keyLookup",
  "fallback-range grant refused",
  "scan filter grant refused",
  "both fallback and scan refused",
  "tight memory hold",
  "unbounded fallback after scan refusal",
] as const;

/** Ties and per-group cuts of text ordered by an ICU collation (`icu-ties-pglite`). */
export const ICU_TIES_REACH = [
  "WITH TIES",
  "WITH TIES kept rows past the limit",
  "WITH TIES after OFFSET",
  "rank per group",
  "dense_rank per group",
  "row_number per group",
  "partitioned by collated text",
  "a second collated key",
  "a key of another type first",
  "NULL among the ties",
  "ICU-equal texts of different bytes",
  "in memory",
  "spilled",
] as const;

/** Refusals beside an open cursor and what they promise (next/testing/refusal-label-beside-cursor). */
export const REFUSAL_LABEL_REACH = [
  "answered beside the cursor",
  "never fits",
  "retried after a reopen",
  "retried on the first owner",
] as const;

/** next/testing/lateral-range-pglite.test.ts: chained LATERALs across table sizes & page-first attempts (B-1). */
export const LATERAL_PAGE_FIRST_REACH = [
  "small inner table",
  "large inner table",
  "page-first attempt with placed CTE",
  "ordered limit",
  "plain limit",
  "bound limit parameter",
  "limit with offset",
  "extra where filter",
] as const;

/** next/testing/lateral-range-pglite.test.ts: volatile WHERE call counts on chained LATERALs (B-2). */
export const LATERAL_VOLATILE_WHERE_REACH = [
  "equality chain",
  "range chain",
  "count second lateral",
  "max second lateral",
  "second lateral of many rows",
  "always-true nextval predicate",
  "selective nextval predicate",
  "a check that can fail before nextval over a column",
  "insert select",
] as const;

/** next/testing/lateral-range-pglite.test.ts: empty-group LATERAL aggregates under later outer joins (S-2). */
export const LATERAL_OUTER_NULL_EXT_REACH = [
  "count star",
  "count col",
  "sum",
  "max",
  "coalesce sum",
  "array_agg",
  "is null filter",
  "chained lateral after full join",
  "nested left before full join",
  "derived right join",
] as const;

/** next/testing/correlated-key-pglite.test.ts: keys computed from the outer row, and what asks. */
export const CORRELATED_KEY_REACH = [
  "column key",
  "arithmetic key",
  "parameter key",
  "COALESCE key",
  "key over both rows",
  "function key",
  "text key",
  "CASE key",
  "cast key",
  "key that can fail",
  "equals",
  "IS NOT DISTINCT FROM",
  "range",
  "one condition",
  "inner condition",
  "outer condition",
  "condition on the outer row alone",
  "a second expression key",
  "count",
  "other aggregate",
  "first row",
  "EXISTS",
  "NOT EXISTS",
  "IN",
  "NOT IN",
  "ANY or ALL",
  "derived source",
  "joined source",
  "empty source",
  "a key computed again beside other outer values",
  "rows with different answers",
  "a DELETE of some rows",
  "an UPDATE to the answer",
] as const;

/** next/testing/planning-fixes-review-pglite.test.ts: entries that hide the LATERAL steps. */
export const HIDDEN_ALIAS_REACH = [
  "aggregate step",
  "first row step",
  "shared prefix",
  "alias of a step used again",
  "count",
  "first row",
  "EXISTS",
  "IN",
] as const;

/** Forced-yield write-path slicing and mutant guards (`write-task-slicing`). */
export const WRITE_TASK_SLICING_REACH = [
  "unique violation at exact suspect yield boundary",
  "unique violation past suspect yield boundary",
  "non-uniform backfill delta rejected from staging",
] as const;

/** Forced-yield DML differential suite (`forced-yield-dml`). */
export const FORCED_YIELD_DML_REACH = [
  "forced-yield bulk insert with concurrent flush and merge",
  "forced-yield update and delete across flushed groups and memtables",
  "forced-yield upsert with 1-row and multi-row conflict paths",
  "forced-yield mid-statement abort",
  "forced-yield savepoint and transaction rollback",
] as const;

/** `checkIntegrity()` while DDL commits (`integrity-beside-ddl`). */
export const INTEGRITY_BESIDE_DDL_REACH = [
  "DROP TABLE during the check",
  "with the indexes",
  "without the indexes",
] as const;

/** Statements of other tabs that wait for a transaction (`ddl-turns-pglite`). */
export const DDL_TURNS_REACH = [
  "DDL after another tab's DDL",
  "an ALTER after another ALTER of its table",
  "a write after another tab's DDL",
  "refused by what it waited for",
  "allowed by what it waited for",
  "refused before its turn",
  "DROP INDEX after reindex()",
  "reindex() after DROP INDEX",
  "DROP after compact()",
  "compact() after DROP",
  "checkIntegrity() beside DDL",
  "after a rolled back transaction",
] as const;

/** DDL with texts and names that hold SQL's own marks (`ddl-text-pglite`). */
export const DDL_TEXT_REACH = [
  "a text of double quotes alone",
  "a semicolon in a text",
  "a comment mark in a text",
  "dollar-quoted",
  "a comment with marks between words",
  "a semicolon and a comment at the end",
  "CHECK",
  "generated column",
  "view",
  "CREATE TABLE AS",
  "enum labels",
  "trigger body",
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

/** next/testing/shared-prefix-pglite.test.ts: chains of LATERAL sources and what reads their prefix. */
export const SHARED_PREFIX_REACH = [
  "first row step",
  "count step",
  "rows step",
  "step with a join condition over an earlier source",
  "recursive step with bare names",
  "step over a derived source",
  "step that reads an older source",
  "derived base",
  "joined base",
  "guard before a join condition that can fail",
  "join after the chain",
  "FULL JOIN after the chain",
  "no filter",
  "EXISTS filter",
  "NOT EXISTS filter",
  "column filter",
  "typo in the filter",
  "typo in a step",
  "columns",
  "whole row",
  "whole row of a step that gave no row",
  "output name in ORDER BY",
  "grouped",
  "alias of a step used again in a subquery",
  "ambiguous name",
  "no query around it",
  "derived table around it",
  "derived table with a LATERAL after it",
  "CTE around it",
  "correlated subquery around it",
  "UPDATE or DELETE around it",
] as const;

/** LATERAL steps before and after a FULL JOIN: what the last step reads, and what was removed. */
export const FULL_JOIN_PREFIX_REACH = [
  "last step reads b",
  "last step reads x0",
  "last step reads z0",
  "last step reads z1",
  "last step reads both sides",
  "two FULL JOINs",
  "two steps before",
  "a row added beside a step that removes rows",
] as const;

/** next/testing/trigger-body-rows-pglite.test.ts: bodies whose rows were computed without a query. */
export const TRIGGER_BODY_ROWS_REACH = [
  "INSERT of every type",
  "INSERT of computed values",
  "INSERT of two rows",
  "INSERT that later rows find",
  "UPDATE by one key",
  "UPDATE by several keys",
  "UPDATE by two columns",
  "UPDATE of several rows",
  "more rows than are computed",
  "UPDATE that moves the key",
  "condition on the event",
  "condition on the target",
  "DELETE",
  "INSERT that references",
  "INSERT that references the row",
  "UPDATE that references",
  "DELETE of a parent",
  "target rows in memory",
  "target rows in flushed groups",
  "target rows in both",
  "generated column in the target",
  "generated column in an updated row",
  "INSERT statement",
  "UPDATE statement",
  "DELETE statement",
  "ON CONFLICT",
  "RETURNING",
  "in a transaction",
  "savepoint rolled back",
  "memory refused",
  "refused with 22003",
  "refused with 22012",
  "refused with 22P02",
  "refused with 23001",
  "refused with 23502",
  "refused with 23503",
  "refused with 23505",
  "refused with 23514",
] as const;

/** next/testing/existence-join-columns-pglite.test.ts: the joins its queries ran as. */
export const EXISTENCE_JOIN_COLUMNS_REACH = [
  "semi join",
  "anti join",
  "mark join",
  "semi join with a condition",
  "anti join with a condition",
  "mark join with a condition",
  "no equal keys",
  "nothing gathered",
  "a text of the outer rows left out",
  "a text of the subquery left out",
  "a text only the condition reads",
  "a condition over both tables of the outer query",
  "a join below that is asked for less",
  "an outer join below that is asked for less",
  "two existence joins",
  "a NULL answer",
  "spilled",
] as const;
