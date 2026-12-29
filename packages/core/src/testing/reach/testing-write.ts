/** Declared reach states for write, DDL, trigger, maintenance, and durability campaigns under next/testing. */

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

/** `next-integrity-under-writes`: checkIntegrity() beside a writer that never pauses. */
export const INTEGRITY_UNDER_WRITES_REACH = [
  "transactions committed during the check",
  "roots published during the check",
  "damage reported",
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

/** Ownership transitions wait across native publication, while synchronous reservations progress. */
export const STORAGE_MUTATION_REACH = [
  "reservations during publish",
  "abort held",
  "discard held",
  "seal held",
  "transitions drain",
  "audit after interleaving",
] as const;

/** Each original write-differential seed retains all steps under all three task schedules. */
export const WRITE_DIFFERENTIAL_CLOCK_STATES = [
  "real clock",
  "every third check",
  "every seventh check",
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

/** A read inside a writable transaction, decided beside its writer (writable-transaction-read-wait). */
export const WRITABLE_TRANSACTION_READ_REACH = [
  "served",
  "refused typed",
  "after a write in the transaction",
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
  "write after rollback",
  "write after release",
  "write prefix retained",
  "rollback snapshot boundary",
  "failed write snapshot",
] as const;

/** Async sequence callers stop at cancellation before continuing batched inputs. */
export const OWNER_SEQUENCE_PRESSURE_STATES = [
  "plain sequence expression",
  "case then sequence expression",
  "case else sequence expression",
  "last value",
  "remaining values",
  "no later sequence call",
  "statement rolled back",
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

export const SEQUENCE_BYTES_REACH = [
  "empty",
  "large",
  "shared prefix",
  "caller mutation",
  "PG exact",
  "zero",
] as const;

/** `next/testing/flush-beside-waiting-read.test.ts`: a flush short of memory beside a read. */
export const FLUSH_BESIDE_READ_REACH = [
  "the flush started over, and the read waited for it",
  "hundreds of memtables",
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

export const CATALOG_DDL_PERSISTENCE_REACH = [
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

/** A kept foreign key's support index across DROP COLUMN, credited from the catalog. */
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

/** A built foreign-key support's lifetime across ALTERs and migrations. */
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

export const ROW_RULES_FK_REACH = [
  "published source",
  "resident source",
  "OLD wrapper preserved",
  "CHECK rollback",
  "generated recomputed",
  "statement atomicity",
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

export const CATALOG_INSPECTION_ENTRY_REACH = ["native", "stand-in"] as const;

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

/** next/testing/upsert-together-pglite.test.ts: where the old rows are, and how statements end. */
export const UPSERT_TOGETHER_REACH = [
  "computed together, rows in flushed groups",
  "computed together, rows in memory",
  "computed together, rows in both",
  "computed together, generated column",
  "generated text input",
  "generated numeric input",
  "generated jsonb input",
  "generated column indexed",
  "generated column unique",
  "generated column CHECK",
  "generated column in ON CONFLICT WHERE",
  "generated column RETURNING",
  "generated column partly conflicting",
  "generated column triggers",
  "generated column batched UPDATE triggers",
  "cut into halves",
  "two rows that fail in different ways",
  "ends with 21000",
  "ends with 22012",
  "ends with 23502",
  "ends with 23505",
  "ends with 23514",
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

/** Moving repeat suppression ahead of generated evaluation loses required errors. */
export const MODIFY_DUPLICATE_RULES_REACH = [
  "ignored generated error",
  "statement rollback",
  "duplicate source values",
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

export const SNAPSHOT_IMPORT_BLOCKS_REACH = [
  "blocks gathered into one group",
  "a group ended by its bytes",
  "a block too large to gather",
  "small blocks after a large one",
  "deleted rows before the export",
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

export const WRITER_RESIDENT_DEFER_REACH = [
  "copy deferred to sliced disk route",
  "single admitted owner transferred once",
  "exact suffix after clock deferral",
  "all bytes released",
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

/** Ordinary writer growth is served before an earlier foreign request its holdings block. */
export const WRITER_HOLDER_GROWTH_REACH = [
  "foreign request blocked by the writer's holdings",
  "foreign request admitted after the writer's statement",
  "update growth",
  "no growth at this size",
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
 * it and rolled back (storage generations).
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

export const NATIVE_WRITE_DICTIONARY_PRESSURE_REACH = [
  ...NATIVE_WRITE_OPTIONAL_REACH,
  "actual immutable input bounds",
  "complete plain workspace prepaid",
  "no dictionary retained by plain fallback",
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

/** next/testing/replay-admission.test-support.ts: crash tails replayed through the native open, each
 * seed's reach counted over its drawn histories alone (pinned examples assert none). */
export const REPLAY_ADMISSION_REACH = [
  "multi-row tail",
  "large value tail",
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
  // An index build composed with later rows, its backfill filling an empty memtable past its byte
  // limit before rows land in it, and every replay step held to its charge.
  "index build then rows tail",
  "every step within its charge",
  // Index tails over duplicate/identical values, wide-row backfill, staged commits, and composite
  // narrow keys with duplicates and NULLs.
  "duplicate index values",
  "identical index values",
  // Backfill chunks repeating already-stored keys, including past a 1 MiB key arena.
  "backfill chunk repeating stored keys",
  "backfill chunk repeating a stored key arena past 1 MiB",
  "wide rows index backfill",
  "staged commit tail",
  "composite narrow keys",
  "duplicate keys",
  "null keys",
  // Text keys with 0x00 bytes, escaped by the key encoding.
  "keys with 0x00 bytes",
  "refused read retried",
  // Tails with ALTER, index builds on added columns, and shared wide-key deletes.
  "alter tail",
  "shared-key deletes tail",
  // Allocation oracle: every byte admitted, steps charged 0, and read attempts included.
  "nothing unadmitted",
  "a step charged 0",
  "a read attempt",
  "opened at the exact fit beside a queued admission",
  "one-row groups index backfill",
  "small groups index backfill",
  "index backfill past the row floor",
  "stored deletions under a tail index",
  // Timed holder leaving during open and combined kitchen-sink tail.
  "a timed holder left while the open ran",
  "opened beside a timed holder",
  "kitchen tail",
  "heap within the governor's holdings",
  "an index build's heap independent of its groups",
  "heap sampled near the end",
  "a step charged its bound",
  "a step charged exactly",
  // Index build over a wide in-memory table, and heap sampled inside read attempts.
  "index over a wide memtable",
  "one of 32 columns indexed",
  "heap sampled inside reads",
  // DELETE commits over one to eight indexes and unindexed tables (marks-only growth).
  "delete × index count tail",
  "delete with no index tail",
  "a heap sample at a decoder's return",
  // Deletion marks replayed into memtables and partly deleted groups, and nullable text growth.
  "memtable deletes tail",
  "memtables deleted just past half",
  "partly deleted durable groups tail",
  "groups deleted just past half",
  "mixed-validity text tail",
  "NULL before a value past an arena growth point",
  // Torn and complete multipart transactions; BIGINT, NUMERIC, and INTERVAL column tiers.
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

/**
 * Concurrent schedules of a replay against competing admissions, coarse against precise
 * (testing/replay-coarse-schedule.test.ts).
 */
export const REPLAY_COARSE_SCHEDULE_REACH = [
  "coarse step",
  "precise step",
  "admission queued during replay",
  "admission served during replay",
  "replay waited",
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

/** `checkIntegrity()` while DDL commits (`integrity-beside-ddl`). */
export const INTEGRITY_BESIDE_DDL_REACH = [
  "DROP TABLE during the check",
  "with the indexes",
  "without the indexes",
] as const;

/** Direct batch `db.upsert` past `MODIFY_ROWS` (256) compared with PGlite (`direct-batch-insert.test.ts`). */
export const DIRECT_BATCH_UPSERT_WIDE_REACH = [
  "all-conflict past 256",
  "mixed insert-at-0 update-past-256",
  "conflictWhere filtered past 256",
  "generated column updated past 256",
  "duplicate past 256 raises 21000",
] as const;

/** Random write batches up to 3,000 rows with conflicts past place 255 against PGlite (`large-batch-writes-pglite.test.ts`). */
export const LARGE_BATCH_WRITES_REACH = [
  "conflict past place 255",
  "more than 256 conflicts in one batch",
  "conflictWhere past place 255",
  "RETURNING on batch past 256",
  "rules or generated column past 256",
  "FTS past 256",
  "trigger past 256",
  "foreign key past 256",
  "omitted defaults past 256",
  "secondary arbiter ON CONFLICT past 256",
  "db.update() past 256",
  "rolled back transaction",
] as const;
