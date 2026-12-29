/** Declared reach states for SQL, planner, expression, and query campaigns under next/testing. */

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
  "refused in a query that ends by itself",
  "refused in a cursor",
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
  "a table that references itself, with a child",
  "a reference in the child's own key",
  "both, no trigger",
  "both, a trigger",
  "a composite key",
  "two foreign keys over one column",
  "two foreign keys over two columns",
  "a grandchild",
  "a trigger",
  "two keys over one column",
  "two keys that share a column",
  "a row that two keys change",
  "a child under two tables, refused",
  "accepted by PostgreSQL",
  "accepted by PostgreSQL in two steps",
  "accepted by PostgreSQL, with a trigger",
  "a row that two keys change, in two steps beside a trigger",
  "refused by PostgreSQL, with a trigger",
  "refused by a unique key",
] as const;

/** The third test of key-shift-pglite.test.ts: which references followed, beside which rules. */
export const KEY_FOLLOW_REACH = [
  "generated text of the parent",
  "generated NUMERIC of the parent",
  "generated JSON of the parent",
  "generated from the key of the parent",
  "CHECK of the key of the parent",
  "CHECK that builds text of the parent",
  "CHECK of a NUMERIC of the parent",
  "generated text of the child",
  "generated NUMERIC of the child",
  "generated JSON of the child",
  "generated from the key of the child",
  "CHECK of the key of the child",
  "CHECK that builds text of the child",
  "CHECK of a NUMERIC of the child",
  "NOT ENFORCED",
  "without a clause",
  "ON UPDATE CASCADE",
  "NOT ENFORCED, found by an index",
  "NOT ENFORCED, found without an index",
  "references without a parent",
  "ON UPDATE SET NULL",
  "ON UPDATE SET DEFAULT",
  "TEXT key",
  "INT key",
  "BIGINT key",
  "NUMERIC(12,2) key",
  "UUID key",
  "DATE key",
  "stored children",
  "children in memory",
  "a small memory limit",
  "a table that references itself",
  "text built of a key and a reference to it",
  "several children",
  "grandchildren",
  "a key that is a reference",
  "more than one write",
  "long text",
  "a trigger",
  "triggers of several tables",
  "a trigger that fires another",
  "SQL",
  "db.update()",
  "a transaction",
  "rolled back",
  "UPDATE",
  "UPDATE FROM",
  "MERGE",
  "UPDATE of no key",
  "MERGE that inserts too",
  "MERGE of no key",
  "INSERT of no key",
  "RETURNING",
  "refused by a CHECK",
  "together",
  "ordinary writer",
  "native commands",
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

/** next/testing/merge-children-pglite.test.ts: statements that change parents, and how they end. */
export const MERGE_CHILDREN_REACH = [
  "MERGE",
  "UPDATE",
  "ON CONFLICT DO UPDATE",
  "rows that reference themselves",
  "accepted",
  "refused",
  "a trigger of the parent",
  "more keys changed than one write takes",
  "deletes and changes parents",
  "deletes and changes, refused",
  "MERGE, a key with ON UPDATE CASCADE",
  "MERGE, a key with ON UPDATE SET NULL",
  "MERGE, a key with ON UPDATE NO ACTION",
  "MERGE, a key with ON UPDATE RESTRICT",
  "MERGE, a named action on rows that reference themselves",
  "MERGE, a trigger of a child",
  "MERGE, triggers of two children",
  "MERGE, a trigger that fires another",
  "MERGE, a trigger on rows that reference themselves",
] as const;

/** next/testing/merge-rekey-generated.test.ts: primary keys that a MERGE changes and hands on. */
export const MERGE_REKEY_REACH = [
  "as it chooses",
  "row by row",
  "native commands",
  "refused",
  "refused with 23",
  "CASCADE, left out",
  "CASCADE, CASCADE",
  "SET NULL, left out",
  "SET NULL, CASCADE",
  "SET DEFAULT, left out",
  "SET DEFAULT, CASCADE",
  "NOT ENFORCED",
  "reference in the key, left out",
  "reference in the key, CASCADE",
  "reference in the key, NOT ENFORCED",
  "a trigger on the children",
  "a trigger, NOT ENFORCED with RESTRICT",
  "retention 0",
  "a deleted key goes to a changed row",
  "a changed key goes to a changed row",
  "a deleted key goes to a new row",
  "a changed key goes to a new row",
  "a later round",
] as const;

/** next/testing/upsert-unique-pglite.test.ts: unique values that an upsert hands from row to row. */
export const UPSERT_UNIQUE_REACH = [
  "PostgreSQL refuses it for the order of its rows",
  "PostgreSQL accepts it in this order",
  "two rows end on one value",
  "from an updated row to an updated one",
  "from an updated row to a new one",
  "two rows swap",
  "the primary key is the conflict target",
  "a unique column is the conflict target",
] as const;

/** next/testing/merge-rekey-pglite.test.ts: the same rows as PostgreSQL, and old keys that lead on. */
export const MERGE_REKEY_PGLITE_REACH = [
  "as it chooses",
  "row by row",
  "native commands",
  "both refuse",
  "refused with 0A000",
  "a retired key is refused",
  "children of a changed key, ON UPDATE left out",
  "children of a changed key, ON UPDATE CASCADE",
  "children of a changed key, ON UPDATE SET NULL",
  "children of a changed key, ON UPDATE SET DEFAULT",
  "children of a changed key, ON UPDATE NO ACTION",
  "children of a changed key, ON UPDATE RESTRICT",
  "children of a deleted key, ON DELETE CASCADE",
  "children of a deleted key, ON DELETE SET NULL",
  "children of a deleted key, ON DELETE SET DEFAULT",
  "children of a deleted key, ON DELETE NO ACTION",
  "children of a deleted key, ON DELETE RESTRICT",
  "a parent that references itself",
  "a trigger of the children",
  "a trigger of the parent",
  "a deleted key goes to a changed row",
  "a changed key goes to a changed row",
  "a deleted key goes to a new row",
  "a changed key goes to a new row",
  "keys go in a circle",
  "a row with old keys changes its key again",
  "hundreds of rows",
  "rolled back first",
  "reopened",
  "compacted and reopened",
] as const;

/** next/testing/reused-key-pglite.test.ts: a MERGE that gives a deleted key to another row. */
export const REUSED_KEY_REACH = [
  "refused, the key goes to an UPDATE",
  "refused, the key goes to an INSERT",
  "refused, ON DELETE CASCADE",
  "refused, ON DELETE SET NULL",
  "refused, ON DELETE SET DEFAULT",
  "refused, ON UPDATE left out",
  "refused, ON UPDATE CASCADE",
  "refused, ON UPDATE SET NULL",
  "refused, ON UPDATE SET DEFAULT",
  "refused, ON UPDATE RESTRICT",
  "refused, ON UPDATE NO ACTION",
  "refused, two keys",
  "refused, a grandchild",
  "refused, a trigger, as it chooses",
  "refused, a trigger, row by row",
  "refused, a trigger, native commands",
  "accepted, the key goes to an UPDATE",
  "accepted, the key goes to an INSERT",
  "accepted, ON DELETE CASCADE",
  "accepted, ON DELETE SET NULL",
  "accepted, ON DELETE SET DEFAULT",
  "accepted, ON DELETE RESTRICT",
  "accepted, ON DELETE NO ACTION",
  "accepted, ON UPDATE left out",
  "accepted, ON UPDATE CASCADE",
  "accepted, ON UPDATE SET NULL",
  "accepted, ON UPDATE SET DEFAULT",
  "accepted, ON UPDATE RESTRICT",
  "accepted, ON UPDATE NO ACTION",
  "accepted, with children",
  "accepted, two keys",
  "accepted, a grandchild",
  "accepted, a trigger, as it chooses",
  "accepted, a trigger, row by row",
  "accepted, a trigger, native commands",
  "accepted, no deleted key is taken",
  "accepted, a changed key is taken",
  "the default is a deleted key that is taken",
  "a child gets the key of a deleted row, ON DELETE CASCADE",
  "a child gets the key of a deleted row, ON DELETE SET NULL",
  "a child gets the key of a deleted row, ON DELETE SET DEFAULT",
  "a child gets the key of a deleted row, ON DELETE RESTRICT",
  "a child gets the key of a deleted row, ON DELETE NO ACTION",
  "PostgreSQL refuses it",
] as const;

/** next/testing/shared-column-pglite.test.ts: the actions of two foreign keys over one column. */
export const SHARED_COLUMN_REACH = [
  "UPDATE, one key",
  "UPDATE, two keys",
  "UPDATE, two tables",
  "UPDATE, a composite key",
  "UPDATE, first left out",
  "UPDATE, first CASCADE",
  "UPDATE, first SET NULL",
  "UPDATE, first SET DEFAULT",
  "UPDATE, first RESTRICT",
  "UPDATE, first NO ACTION",
  "UPDATE, second left out",
  "UPDATE, second CASCADE",
  "UPDATE, second SET NULL",
  "UPDATE, second SET DEFAULT",
  "UPDATE, second RESTRICT",
  "UPDATE, second NO ACTION",
  "UPDATE, several rows",
  "UPDATE, a unique reference",
  "UPDATE, a NULL reference",
  "UPDATE, refused with 23001",
  "UPDATE, refused with 23503",
  "DELETE, one key",
  "DELETE, two keys",
  "DELETE, two tables",
  "DELETE, a composite key",
  "DELETE, first CASCADE",
  "DELETE, first SET NULL",
  "DELETE, first SET DEFAULT",
  "DELETE, first RESTRICT",
  "DELETE, first NO ACTION",
  "DELETE, second CASCADE",
  "DELETE, second SET NULL",
  "DELETE, second SET DEFAULT",
  "DELETE, second RESTRICT",
  "DELETE, second NO ACTION",
  "DELETE, several rows",
  "DELETE, a unique reference",
  "DELETE, a NULL reference",
  "DELETE, refused with 23001",
  "DELETE, refused with 23503",
  "UPDATE, a key goes to the next row",
  "UPDATE, a composite key moved whole",
  "UPDATE, a child of two rows",
  "UPDATE of several rows, SET NULL before a key without a clause",
  "UPDATE of several rows, SET DEFAULT before a key without a clause",
  "UPDATE of several rows, RESTRICT before a key without a clause",
  "UPDATE of several rows, NO ACTION before a key without a clause",
  "a trigger, as it chooses",
  "a trigger, row by row",
  "a trigger, native commands",
] as const;

/** next/testing/linked-keys-pglite.test.ts: foreign keys linked by the columns they share. */
export const LINKED_KEYS_REACH = [
  "UPDATE",
  "UPDATE ... FROM",
  "MERGE",
  "2 keys",
  "3 keys",
  "4 keys",
  "CASCADE beside a key that follows",
  "SET NULL beside a key that follows",
  "SET DEFAULT beside a key that follows",
  "RESTRICT beside a key that follows",
  "NO ACTION beside a key that follows",
  "CASCADE, UNIQUE, a key is passed along",
  "SET NULL, UNIQUE, a key is passed along",
  "SET DEFAULT, UNIQUE, a key is passed along",
  "NO ACTION, UNIQUE, a key is passed along",
  "linked only through a third key",
  "all linked keys move the children",
  "a key is passed along",
  "a key is passed along, refused for the order of the rows",
  "a key is passed along to a column of two sources, referenced by a loose key",
  "a key that is not enforced",
  "refused with 23001",
  "refused with 23503",
  "refused with 23505",
  "refused in both, for another reason",
  "a trigger, as it chooses",
  "a trigger, row by row",
  "a trigger, native commands",
] as const;

/** next/testing/trigger-key-shift-pglite.test.ts: bodies that find children by a key that changes. */
export const TRIGGER_KEY_SHIFT_REACH = [
  "fresh keys, as it chooses",
  "fresh keys, row by row",
  "fresh keys, native commands",
  "down, as it chooses",
  "down, row by row",
  "down, native commands",
  "up, as it chooses",
  "up, row by row",
  "up, native commands",
  "chain, as it chooses",
  "chain, row by row",
  "chain, native commands",
  "UPDATE, as it chooses",
  "UPDATE, row by row",
  "UPDATE, native commands",
  "MERGE, as it chooses",
  "MERGE, row by row",
  "MERGE, native commands",
  "ON CONFLICT, as it chooses",
  "ON CONFLICT, row by row",
  "ON CONFLICT, native commands",
  "a key is taken before it is free, as it chooses",
  "a key is taken before it is free, row by row",
  "a key is taken before it is free, native commands",
  "a circle is refused, as it chooses",
  "a circle is refused, row by row",
  "a circle is refused, native commands",
  "a circle that no body can tell",
  "only a child's trigger can tell, as it chooses",
  "only a child's trigger can tell, row by row",
  "only a child's trigger can tell, native commands",
  "reads by OLD.k",
  "reads by NEW.k",
  "updates by OLD.k",
  "updates by NEW.k",
  "clears by OLD.k",
  "clears by NEW.k",
  "deletes by OLD.k",
  "deletes by NEW.k",
  "inserts by OLD.k",
  "inserts by NEW.k",
  "leaves the references alone by OLD.k",
  "leaves the references alone by NEW.k",
  "notes the key by OLD.k",
  "notes the key by NEW.k",
  "children with a trigger: UPDATE",
  "children with a trigger: DELETE",
  "children with a trigger: INSERT",
  "children with a trigger: grandchildren",
  "children with a trigger: other children",
  "a body on either side of the action",
  "a row is inserted too",
  "a row takes the key of a deleted one",
] as const;

/** next/testing/trigger-rounds-pglite.test.ts: triggers of child tables that share no reference. */
export const TRIGGER_ROUNDS_REACH = [
  "fresh keys, as it chooses",
  "fresh keys, row by row",
  "fresh keys, native commands",
  "down, as it chooses",
  "down, row by row",
  "down, native commands",
  "up, as it chooses",
  "up, row by row",
  "up, native commands",
  "the keys of deleted rows, as it chooses",
  "the keys of deleted rows, row by row",
  "the keys of deleted rows, native commands",
  "rows inserted with the keys of deleted rows, as it chooses",
  "rows inserted with the keys of deleted rows, row by row",
  "rows inserted with the keys of deleted rows, native commands",
  "rows inserted with the keys of moved rows, as it chooses",
  "rows inserted with the keys of moved rows, row by row",
  "rows inserted with the keys of moved rows, native commands",
  "rows inserted before their keys are free, of deleted rows",
  "rows inserted before their keys are free, of moved rows",
  "a key that no action goes by, as it chooses",
  "a key that no action goes by, row by row",
  "a key that no action goes by, native commands",
  "in a trigger body, as it chooses",
  "in a trigger body, row by row",
  "in a trigger body, native commands",
  "a circle is refused, as it chooses",
  "a circle is refused, row by row",
  "a circle is refused, native commands",
  "a circle that no body can tell",
  "notes the row",
  "changes a child of the next row",
  "deletes a child of the next row",
  "changes children that have a parent",
  "deletes children that have a parent",
  "children moved by two keys, as it chooses",
  "children moved by two keys, row by row",
  "children moved by two keys, native commands",
  "grandchildren moved by two ways, as it chooses",
  "grandchildren moved by two ways, row by row",
  "grandchildren moved by two ways, native commands",
  "changes a common row",
  "changes a common row: the parent's trigger, and a BEFORE trigger of a child",
  "changes a common row: AFTER triggers of two children",
  "changes a common row: BEFORE triggers of two children",
  "changes a common row: a child's trigger, and a BEFORE trigger of a grandchild",
  "takes from a common sequence",
  "takes from a common sequence: the parent's trigger, and a BEFORE trigger of a child",
  "takes from a common sequence: AFTER triggers of two children",
  "takes from a common sequence: BEFORE triggers of two children",
  "takes from a common sequence: a child's trigger, and a BEFORE trigger of a grandchild",
  "one row to free keys, no trigger",
  "one row to free keys, a trigger on the parent",
  "one row to free keys, a trigger on the child",
  "one row to free keys, triggers on both",
  "hundreds of rows to free keys, no trigger",
  "hundreds of rows to free keys, a trigger on the parent",
  "hundreds of rows to free keys, a trigger on the child",
  "hundreds of rows to free keys, triggers on both",
] as const;

/** next/testing/crossed-keys-pglite.test.ts: foreign-key actions that meet in one column. */
export const CROSSED_KEYS_REACH = [
  "UPDATE",
  "MERGE",
  "a single row",
  "several rows, one key handed on",
  "refused: a circle",
  "refused: a key is passed along",
  "refused: two columns",
  "refused: an action that writes something else",
  "a grandchild",
  "a UNIQUE column",
  "a trigger, as it chooses",
  "a trigger, row by row",
  "a trigger, native commands",
] as const;

/** next/testing/rekey-paths-pglite.test.ts: keys that change where two foreign keys write one column. */
export const REKEY_PATHS_REACH = [
  "UPDATE",
  "FROM",
  "MERGE",
  "upsert",
  "update()",
  "named by old keys",
  "one row",
  "several rows, new keys",
  "a key passed along",
  "a circle",
  "a second key column changes",
  "a parent moves to another tenant",
  "a child written with an old key",
  "a child written with an old key beside a NULL",
  "a child found by its old key",
  "an old key is refused",
  "refused with 0A000",
  "accepted between two keys",
  "a reference that is not enforced has no parent",
  "a trigger writes an old key",
  "rolled back first",
  "reopened",
  "forwarding off",
  "as it chooses",
  "row by row",
  "native commands",
] as const;

/** next/testing/constraint-names-pglite.test.ts: the names of a table's constraints. */
export const CONSTRAINT_NAMES_REACH = [
  "a CHECK of one column",
  "a CHECK of two columns",
  "a CHECK of no column",
  "a numbered CHECK",
  "a numbered UNIQUE",
  "a numbered FOREIGN KEY",
  "a third FOREIGN KEY of one name",
  "a name given to another kind",
  "a UNIQUE that adds no key",
  "a later name for an unnamed UNIQUE",
  "a repeated name",
] as const;

/** next/testing/referential-first-rule-pglite.test.ts: the rule named, and by which path. */
export const REFERENTIAL_FIRST_RULE_REACH = [
  "UPDATE",
  "DELETE",
  "accepted",
  "refused by RESTRICT",
  "refused by NOT NULL",
  "refused by a foreign key",
  "refused by a unique key",
  "refused by a CHECK",
  "grandchildren",
  "a trigger of the parent",
  "a later key without its parent in an earlier row",
  "a moved row that has two references",
  "two unique keys of the statement's rows",
  "a row that moves with its parent and sets its other reference: accepted",
  "a row that moves with its parent and sets its other reference: refused for the other key",
  "a body writes what an action wrote: accepted",
  "a body writes what an action wrote: refused for the other key",
  "a body writes what an action wrote, with a generated reference: accepted",
  "a body writes what an action wrote, with a generated reference: refused for the other key",
  "as the engine chooses",
  "on the ordinary writer",
  "by native commands",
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

/** Cooperative pacing inside one coalesced scan window, not only at batch/operator boundaries. */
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

/** Standalone load errors must already have an observer while planning is yielded. */
export const WINDOW_CANCEL_REJECTION_REACH = [
  "dictionary pending",
  "cancel while yielded",
  "rejection observed",
] as const;

/** A generated refusal campaign: both outcomes, compared against PostgreSQL. */
export const REFUSAL_STATES = ["refused", "accepted"] as const;

/**
 * RANGE offset frames over non-integer keys against PostgreSQL: exact NUMERIC around 2^53 and with
 * fractions, NUMERIC NaN / ±Infinity peers, float ±Infinity and NaN peers, and temporal keys with
 * interval offsets (refused with 0A000 until lowering supports them).
 */
export const RANGE_KEY_STATES = [
  "numeric exact",
  "numeric special",
  "float infinite",
  "float NaN",
  "temporal",
] as const;

/** Frame offset errors against PostgreSQL. */
export const FRAME_OFFSET_STATES = [
  "accepted",
  "null offset",
  "negative offset",
  // A constant string takes the type its unit or key wants; an INTERVAL suits no numeric key.
  "string offset accepted",
  "interval offset refused",
  // Signed zero is zero; ROWS / GROUPS round decimals to bigint; a decimal on an integer RANGE
  // key is PostgreSQL's 0A000.
  "signed zero accepted",
  "rounded offset accepted",
  "numeric offset on an integer key",
  // A ROWS / GROUPS offset past bigint (1e400) is 22003.
  "bigint out of range",
  // Signed bigint bounds: 2^63 - 1 runs, -2^63 is negative (22013).
  "bigint maximum accepted",
  "bigint minimum negative",
] as const;

/** HAVING names against PostgreSQL. */
export const HAVING_NAME_STATES = [
  "accepted",
  "unknown column",
  "ungrouped column",
  "unknown table",
] as const;

/**
 * NULL keys in RANGE offset frames against PostgreSQL: for a non-NULL current row, NULLs sort
 * below every key (NULLS FIRST) or above (NULLS LAST), so a frame that runs to that end includes
 * them; a NULL row's frame is its NULL peers.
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
  // Checked against PGlite's answer for the positive text, negated.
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
  // NOT around a predicate: errors name the operator as written.
  "negated",
  "negated refusal",
  // Front-end passes beneath NOT (upper-case names folded, USING and NATURAL joins merged).
  "upper-case names",
  "using join",
  "natural join",
  "merged column compared",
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

/**
 * Requests across the first welcome keep issue order, and a call cancelled before its request was
 * sent ends with no effect.
 */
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
  // The queue uses one sender across reconnects too.
  "issued while an earlier request is copied",
  "transaction committed",
  "transaction across a reconnect",
  "on the first connection",
  "on a reconnect",
  "on a replace",
  "a connection replaced before its drain",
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

/** What a lax JSON_TABLE column path finds in nested JSON. */
export const JSON_TABLE_PATHS_REACH = ["found", "missing", "into an array"] as const;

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

/** Runtime text casts must validate syntax, including unselected spelling features. */
export const JSON_VALIDATION_REACH = [
  "array comma",
  "object comma",
  "leading zero",
  "exponent",
  "escape",
  "valid decimal",
] as const;

/**
 * Decimals in the JSON of a constant JSON_TABLE, which keep their spelling ("scale preserved by
 * PG"), read directly or through a CTE; "typed refusal" is a document that comes from a row.
 */
export const JSON_MATERIALIZED_REACH = [
  "direct",
  "CTE",
  "typed refusal",
  "negative",
  "scale preserved by PG",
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

/** Output rendering depends on explicit bigint operands, not an implicit widening. */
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

/** Current-row offset expressions must obey downstream window demand. */
export const WINDOW_OFFSET_DEMAND_REACH = [
  "offset coercion errors",
  "lag",
  "lead",
  "zero demand",
  "error demanded",
  "error after demand",
  "column offset",
  "expression offset",
  "NULL offset",
  "negative offset",
  "zero offset",
  "offset larger than partition",
  "default error demanded",
  "default error after demand",
  "volatile offset with non-volatile default",
  "non-volatile offset with volatile default",
  "multiple functions",
  "multiple partitions",
  "text values",
  "numeric values",
  "spilled cap",
  "resident cap",
  "cancelled cursor",
  "subquery",
  "error after small partitions",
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
  "parts without a group side by side",
  "a group repeated no times between them",
  "a group in a group",
  "a group repeated",
  "grouping key",
  "spooled plan",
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

export const EXPRESSION_FENCE_REACH = [
  "shallow ambient stack",
  "join key",
  "sort key",
  "cancelled suspension",
  "helper close fence",
  "no post-cancel rows",
  "cleanup zero",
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

export const FTS_SELECTOR_REACH = [
  "reader17 barrier",
  "writer17 barrier",
  "manifest19 barrier",
  "commit body10",
  "wide sequence preserved",
  "checksummed roundtrip",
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

export const SEQUENCE_CAP_REACH = [
  "string",
  "array",
  "NULL bitmap",
  "exact boundary",
  "next byte refuses",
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

/** next/testing/filtered-scan-memory-pglite.test.ts: filters over the columns of stored rows. */
export const FILTERED_SCAN_MEMORY_REACH = [
  "one table",
  "joins",
  "recent rows only",
  "stored and recent rows",
  "a query",
  "a cursor",
  "a filter over five columns and more",
  "smaller batches",
  "a long result under a small cap",
] as const;
/** next/testing/wide-rows-small-table-pglite.test.ts: tables of tens of rows with wide values. */
export const WIDE_ROWS_SMALL_TABLE_REACH = [
  "stored rows, then rows in memory",
  "rows in memory only",
  "stored rows only",
  "stored rows were deleted",
  "values of 1 MB and more",
  "ends by itself",
  "a cursor",
  "a cap of 24 MiB",
  "a cap of 32 MiB",
  "a cap of 64 MiB",
  "all rows",
  "sorted with a limit",
  "a limit",
  "grouped",
  "joined",
] as const;

/** next/testing/shared-scalar-pressure.test.ts: one subquery used twice, with no memory free. */
export const SHARED_SCALAR_PRESSURE_REACH = [
  "an integer",
  "a count",
  "a decimal",
  "a short text",
  "a wide text",
  "stored rows",
  "rows in memory",
] as const;

/** next/testing/cap-walk.test.ts: one query at every memory cap, a MiB at a time. */
export const CAP_WALK_REACH = [
  "all rows",
  "filtered rows",
  "a limit",
  "an expression",
  "distinct rows",
  "distinct values",
  "groups",
  "sorted",
  "sorted with a limit",
  "a window",
  "a join",
  "a union",
  "one key",
  "an index",
  "ends by itself",
  "a cursor",
  "refused at the smaller caps",
  "several wide values in a row",
  "a row alone, in new buffers",
  "rows in memory only",
  "stored rows only",
  "stored rows, then rows in memory",
] as const;

/** Wide plans over few rows, each in a fresh database, at caps around what they reserve. */
export const WIDE_PLAN_CAPS_REACH = [
  "stored values alone",
  "a condition over a made value",
  "a made value in the rows",
  "hundreds of operators",
  "rows in memory",
  "stored rows only",
  "refused at the smaller caps",
  "a cap above 512 MiB",
  "more than its least with memory free",
] as const;

/** next/testing/wide-plan-caps.test.ts: joins above a late sort, in memory that is just too small. */
export const LATE_LEAST_JOINS_REACH = [
  "least form of the late plan",
  "ordinary after a refusal",
  "ordinary while sized",
  "full form of the ordinary plan",
  "least form of the ordinary plan",
  "refused as the ordinary plan is",
] as const;

/** next/testing/compact-join-pglite.test.ts: joins with compact buffers in the memory they reserve. */
export const COMPACT_JOIN_REACH = [
  "inner",
  "left",
  "right",
  "full",
  "semi",
  "anti",
  "mark",
  "left, of numbers alone, larger batches after the first",
  "inner spilled",
  "left spilled",
  "right spilled",
  "full spilled",
  "semi spilled",
  "anti spilled",
  "mark spilled",
  "a step was lent",
  "rows of 300 KB and more spilled",
  "joined in chunks",
  "a partition split again",
  "spilled in a query that ends by itself",
  "spilled in a cursor",
  "stored rows",
  "rows in memory",
] as const;

/** next/testing/operator-minimum-pglite.test.ts: each operator with no more than its minimum. */
export const OPERATOR_MINIMUM_REACH = [
  "filtered scan",
  "a small stored table with deleted rows",
  "GROUP BY",
  "one group",
  "DISTINCT",
  "DISTINCT ON",
  "join",
  "join on text it builds",
  "widened after a phase",
  "the least cap",
  "a later phase",
  "semi join",
  "window",
  "ORDER BY",
  "set operation",
  "alone",
  "first term of a recursion",
  "once per row",
  "beside another nested plan",
  "a hash aggregate that cannot hand over",
  "a query that ends by itself",
  "a cursor",
] as const;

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

export const FTS_INLINE_MUTATION_REACH = [
  "wide commit LSN",
  "cancelled record rebound",
  "stable checkpoint prefix",
  "bounded journal pages",
  "journal growth boundary",
  "denied before entries",
  "cancel after k",
  "constant-time commit",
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

/** Retirement at every awaited preparation edge must dominate its row claim. */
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

export const FTS_CLAIM_CODEC_REACH = [
  "valid flag",
  "invalidated flag",
  "wide identity",
  "fixed final byte",
  "reserved flags refused",
  "missing flag refused",
  "development predecessor refused",
] as const;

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
  "bulk computed integer key",
  "bulk computed date key",
  "bulk computed text key",
  "bulk with generated column",
  "bulk across multiple batches",
  "bulk upsert",
  "bulk merge",
  "referenced key kept",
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

/** Bounded array thresholds and same-space nested capture retain the exact release set. */
export const BOUNDED_RETIREMENT_ARRAY_REACH = [
  "array-4095",
  "array-4096",
  "array-4097",
  "array-8193",
  "mixed-source reentry",
  "bounded resident I/O saving",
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

export const ROOT_PUBLICATION_ORDER_REACH = [
  "batched earlier write and root atomic",
  "unbatched earlier write precedes root",
  "same extent overwrite after root",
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

export const PUBLIC_WORKER_LIFETIME_REACH = ["before-init", "during-resolve", "malformed"] as const;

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

export const NATIVE_BODY_LIFETIME_REACH = [
  "computed rows",
  "query rows",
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
  "refusal told beside a result",
  "refusal told once",
  "refusal with nothing else running",
  "error waits for room",
  "scratch oracle after commits",
  "zero charges",
] as const;

export const LIVE_ERROR_REACH = [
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

export const LIVE_ADMISSION_CLOSE_REACH = [
  "commit durability",
  "begin",
  "room",
  "next frame",
  "next end",
  "frame durability",
  "done",
  "cleaned",
  "dependencies",
  "copy",
  "deliver",
  "handle",
  "runtime",
  "zero charges",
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

/** The write engine's lifetime holdings and idle spill (GOVERNOR-WAIT-POLICY). */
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

/** A native trigger statement on an FTS-indexed table ends without waiting. */
export const NATIVE_COMMAND_FTS_END_REACH = [
  "keyed delete ended",
  "nothing deleted",
  "published source",
  "resident source",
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
 * Generated late Top-N key types and parameterized LIMIT coverage (executor-late-sort.test.ts).
 */
export const LATE_SORT_KEY_TYPES_REACH = [
  "text",
  "decimal",
  "uuid",
  "date",
  "bool",
  "timestamp",
  "interval",
  "enum",
  "param-late",
  "param-zero",
  "param-null",
  "param-over-batch",
  "literal-late",
  "offset",
  "descending",
  "ascending",
  "nulls-first",
  "nulls-last",
] as const;

export const GROUP_AGGREGATE_NATIVE_REACH = [
  "OPFS",
  "IndexedDB",
  "real stored source",
  "pristine record",
  "old pin valid",
  "delete fallback",
  "publication and reopen",
  "extent inventory audit",
  "zero charges",
  "index runs merged",
  "summary refs unchanged",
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

export const GROUP_AGGREGATE_NATIVE_INT_REACH = [
  ...GROUP_AGGREGATE_NATIVE_REACH,
  "continued writes",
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

/** Keyed UPDATEs of wide values (next/testing/keyed-update-sizing.test.ts). */
export const KEYED_UPDATE_SIZING_REACH = [
  "written",
  "refused typed",
  "table holds wide values",
  "update over 2 MiB",
  "key by parameter",
  "key by literal",
] as const;

/** Casts to text against their input-size bounds (next/testing/expression-bound-census.test.ts). */
export const EXPRESSION_BOUND_CENSUS_REACH = [
  "numeric below one",
  "numeric with a whole part",
  "negative numeric",
  "scale above precision",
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

/** Schema-DSL names that would equal a name the engine mints: each refused. */
export const NEXT_SCHEMA_NAME_REACH = [
  "table name",
  "column name",
  "a stored view's source binding",
  "a SQL table spelled like that binding without NUL",
  "a constraint name",
  "a column a migration adds",
  "a foreign key a migration adds",
] as const;

/** Whether a NUL-free statement of the same shape ran before a literal holding NUL. */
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
 * elimination (`next/lower/aggregate-pushdown.ts`, `next/testing/planner-rewrites.test.ts`).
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
  "outer column of a subquery of one row",
  "outer column of a count",
  "outer column of EXISTS",
  "outer column in the result of a subquery",
  "outer column of a CTE",
  "outer column of a join side",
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

/** A page whose rows several subqueries choose (next/testing/page-joins-pglite.test.ts). */
export const PAGE_SUBQUERIES_REACH = [
  "two that filter",
  "three that filter",
  "four that filter",
  "five that filter",
  "one in the SELECT list",
  "two in the SELECT list",
  "offset",
  "fewer rows than the page",
  "tried beside shared rows",
  "tried and kept",
  "tried and too few",
] as const;

/** Attempts at a page that find no memory for a scan (next/testing/page-joins-pglite.test.ts). */
export const PAGE_REFUSED_SCANS_REACH = ["no scan", "a small part looked up", "ended"] as const;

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
  ...["2201W", "2201X", "22003", "a NULL count before an OFFSET out of range"],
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
 * are written, what their uses do, which rows were kept for all uses, and where.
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
  "growing values kept",
  "an error",
  "all on scratch pages",
  "some on scratch pages",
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

/** next/testing/repeated-names-pglite.test.ts: statements that PostgreSQL and Minnow agree on. */
export const REPEATED_NAMES_REACH = [
  "refused",
  "3 deep",
  "4 deep",
  "an outer column",
  "a column without an alias",
  "an alias that two of the queries around have",
  "a CTE that reads an outer column",
  "a subquery in FROM",
  "a subquery in the select list",
  "HAVING",
  "*",
  "t.*",
] as const;

/** next/testing/plan-growth-pglite.test.ts: what the statements are, and what their plans copied. */
export const PLAN_GROWTH_REACH = [
  "nothing copied",
  "a part copied",
  "ordinary",
  "a CTE computed once for its size",
  "the rows of a subquery computed once",
  "a CTE read three times",
  "a WITH in a subquery",
  "a recursion",
  "subqueries beside each other in a recursive step",
  "a subquery in the SELECT list of a recursive step",
  "groups",
  "a set operation",
  "a window",
  "EXISTS",
  "NOT EXISTS",
  "IN",
  "a nested EXISTS",
  "a scalar subquery",
  "a scalar subquery of one row",
  "a division in the SELECT list",
  "equal keys leave out an error",
  "a range leaves out an error",
  "21000 in the SELECT list",
  "21000 in an arm of a CASE",
  "a CASE leaves out an error",
  "22012 in the SELECT list",
  "EXISTS of equal keys",
  "a count",
  "reads two outer entries",
  "three subqueries beside each other",
] as const;

/** next/testing/name-scopes-pglite.test.ts: live queries whose rows a write to a table changed. */
export const NAME_SCOPES_LIVE_REACH = [
  "changed by INSERT",
  "changed by UPDATE",
  "changed by DELETE",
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

/** next/testing/lateral-range-pglite.test.ts: unqualified, USING/NATURAL, wildcard, ordinal, alias, derived, FULL JOIN, and fallible WHERE forms on chained LATERALs. */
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

/** next/testing/lateral-range-pglite.test.ts: EXISTS beside chained LATERALs, empty-group aggregate chaining, alias-shadowing, nested refs, and quoted-alias sharing. */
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

/** next/testing/lateral-range-pglite.test.ts: rewrite-on vs rewrite-off parity, positional prefix sharing, and fallback recovery. */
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

/** next/testing/page-first-pglite.test.ts: grant refusals on prefixed & skewed fallbackRange. */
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

/** next/testing/lateral-alias-shadowing-pglite.test.ts: entries that hide the LATERAL steps. */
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

/**
 * SQL conformance (next/testing/sql-conformance-pglite.test.ts): dimensions of the generated
 * corpus. A state counts when a case that carries it agreed with PostgreSQL.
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

export const CORRELATED_AGGREGATE_EXPRESSION_STATES = [
  "integer operands",
  "float operands",
  "numeric operands",
  "bigint operands",
  "temporal operands",
  "overloaded function",
  "common type",
  "outer column",
  "select list",
  "range correlation",
  "bounded",
  "where",
  "lateral",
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

/** Generated DML (next/testing/dml-conformance-pglite.test.ts): the forms that ran, and refusals. */
export const DML_CONFORMANCE_STATES = [
  "insert",
  "untyped constants",
  "DO NOTHING",
  "DO UPDATE",
  "UPDATE FROM",
  "DELETE USING",
  "UPDATE",
  "UPDATE RETURNING",
  "DELETE RETURNING",
  "row comparison",
  "MERGE",
  "no row",
  "INSERT SELECT",
  "UNIQUE arbiter",
  "no arbiter",
  "row-value SET",
  "SET DEFAULT",
  "short VALUES",
  "number as TEXT",
  "transaction",
  "batches",
  "refused batches",
  "refused statement",
] as const;

/** What a drawn name of a table or a column holds. */
const NAME_KINDS_REACH = [
  "relation: plain",
  "relation: dot",
  "relation: qualified",
  "relation: space",
  "relation: quote",
  "relation: upper case",
  "column: plain",
  "column: dot",
  "column: qualified",
  "column: space",
  "column: quote",
  "column: upper case",
] as const;

/** The statements and definitions that read quoted names (next/testing/quoted-names-pglite.test.ts). */
export const QUOTED_NAME_FORMS = [
  "rows a CHECK refuses",
  "a CHECK that names no column of its table",
  "storage opened again",
  "a column renamed",
  "columns added and dropped",
  "an index",
  "ON CONFLICT",
  "a foreign key",
  "a trigger",
  "a view",
  "a join",
  "UPDATE FROM and DELETE USING",
  "a value from no row",
  "DISTINCT over groups and windows",
  "DISTINCT ON",
  "a window ordered by a qualified name",
  "an ordered-set aggregate",
  "a row as JSON",
  "full text",
  "grouping sets",
] as const;
export const QUOTED_NAMES_REACH = [...QUOTED_NAME_FORMS, ...NAME_KINDS_REACH] as const;

/** The same kinds of names in the schema DSL (next/testing/quoted-names-pglite.test.ts). */
export const QUOTED_SCHEMA_NAMES_REACH = [
  "a CHECK refuses a row",
  "a column added to a stored table",
  "read by a typed table",
  ...NAME_KINDS_REACH,
] as const;

/** And through Kysely's builders (packages/kysely/src/quoted-names-pglite.test.ts). */
export const KYSELY_NAMES_REACH = [
  "a CHECK refuses a row",
  "a conflict",
  "a join",
  "relation: plain",
  "relation: space",
  "relation: quote",
  "relation: upper case",
  "column: plain",
  "column: dot",
  "column: qualified",
  "column: space",
  "column: quote",
  "column: upper case",
] as const;

/** Top-N scan boundary histories (`next/testing/topn-scan-boundaries-pglite.test.ts`). */
export const TOPN_SCAN_BOUNDARIES_REACH = [
  "group-pruned",
  "page-pruned",
  "snapshot-pruned",
  "added-column",
  "float8-specials",
  "bigint-over-53bit",
  "long-text-utf8",
  "fat-rows",
  "deletions",
] as const;

/** Exhaustive 3-block Top-N threshold orderings (`next/testing/topn-scan-blocks-pglite.test.ts`). */
export const TOPN_SCAN_BLOCKS_REACH = [
  "DOUBLE PRECISION",
  "REAL",
  "TEXT",
  "BIGINT",
  "DATE",
  "BOOLEAN",
  "group-or-page-pruned",
  "offset-crossing-block",
] as const;

/** Multi-page key batches and fat dense-batch splits (`next/testing/topn-scan-edges-pglite.test.ts`). */
export const TOPN_SCAN_EDGES_REACH = [
  "multi-page-key-batch",
  "multi-page-pruned",
  "fat-dense-batch-fallback",
  "fat-dense-filtered",
] as const;

/** Tight-budget Top-N sparse coalescing with wide text keys (`next/testing/topn-coalesce-memory.test.ts`). */
export const TOPN_COALESCE_MEMORY_REACH = [
  "wide-text-key-unpruned",
  "parallel-1-to-2",
  "parallel-3-to-6",
  "empty-key-pages-released",
  "one-interval-entered",
  "one-interval-reused",
  "refused read taken again in parts",
  "least memory of the scan alone",
  "intervals joined",
  "refused beside joined intervals",
] as const;

/** Steps of a scan without Top-N that were refused memory (`next/testing/scan-step-retry.test.ts`). */
export const SCAN_STEP_RETRY_REACH = [
  "taken again: none",
  "taken again: pushed",
  "taken again: residual, most rows",
  "taken again: residual, few rows",
  "taken again after other batches",
  "refused again",
  "refused with rows left after some were taken",
] as const;

/** Unified reservation fallback paths across outer, phased, and inner plans (`next/testing/late-sort-fallback.test.ts`). */
export const LATE_SORT_FALLBACK_REACH = [
  "outer-reserve",
  "outer-restart",
  "inner-reserve",
  "inner-restart",
  "cancel-no-fallback",
  "snapshot-insert",
  "snapshot-delete",
  "snapshot-compact",
  "cursor-nested-json",
  "cursor-nested-array",
  "cursor-outer-agg",
  "cursor-outer-json-phase",
  "cursor-expanding-concat",
] as const;

/** What phase-wide-rows-pglite.test.ts must reach: each operator over each kind of wide group. */
export const PHASE_WIDE_ROWS_REACH = [
  "sort over a wide key",
  "window over a wide key",
  "projection over a wide key",
  "sort over a document",
  "window over a document",
  "projection over a document",
  "a value of 1 MB and more",
  "a query that ends by itself",
  "a cursor",
] as const;

/** What start-over-pglite.test.ts must reach: inner plans that found no memory beside their reader. */
export const START_OVER_REACH = [
  "one plan computed first",
  "several plans computed first",
  "beside a scalar subquery",
  "beside a set subquery",
  "beside a shared subquery",
  "joined to groups",
  "joined on computed values",
  "a wide parameter",
  "room for the rows",
] as const;

/** What plan-minimum-pglite.test.ts must reach: plans of many operators, by what they are made of. */
export const PLAN_MINIMUM_REACH = [
  "many operators under a small cap",
  "a minimum above the cap",
  "empty tables",
  "small tables",
  "larger tables",
  "seven joins and more",
  "conditions four deep and more",
  "documents in a row",
  "many text columns",
  "a CTE read twice",
  "groups",
  "lists of distinct text in order",
  "windows",
  "a union",
  "a sort",
  "a query that ends by itself",
  "a cursor",
] as const;

/** What grouping-set-rows-pglite.test.ts must reach: where the volatile call stands, and who reads. */
export const GROUPING_SET_ROW_SOURCES = [
  "a column of a derived table",
  "WHERE",
  "WHERE of a derived table",
  "a view",
  "a set operation",
  "a derived table in a join",
  "a derived table in a join that uses a column",
  "WHERE over a join",
  "a derived table beside a LATERAL subquery",
  "a key",
  "a subquery in WHERE",
  "a CTE",
] as const;

export const GROUPING_SET_ROW_READERS = [
  "a query",
  "a derived table with a filter",
  "a join with itself",
  "an IN",
  "INSERT",
  "CREATE TABLE AS",
  "a view of the groups",
] as const;

export const GROUPING_SET_ROW_REACH = [
  ...GROUPING_SET_ROW_SOURCES,
  ...GROUPING_SET_ROW_READERS,
  "HAVING",
  "ORDER BY and LIMIT",
  "DISTINCT",
  "a window",
  "GROUPING",
  "a subquery in an aggregate that reads the row",
  "a subquery that reads a key",
  "an aggregate with an ORDER BY",
  "one repeated set",
] as const;

/**
 * What grouping-set-rows-pglite.test.ts must reach with a primary key in every set, which
 * determines the other columns of its table.
 */
export const GROUPING_SET_KEY_ROWS = [
  "one table",
  "an inner join",
  "a join that uses a column",
  "an outer join",
] as const;

export const GROUPING_SET_KEY_COLUMNS = [
  "a column",
  "a quoted name",
  "a column beside a key that a set leaves out",
  "a whole row",
  "a column of the other table",
] as const;

export const GROUPING_SET_KEY_REACH = [
  ...GROUPING_SET_KEY_ROWS,
  ...GROUPING_SET_KEY_COLUMNS,
  "a volatile condition",
  "a stable condition",
  "a view with a volatile function that is not read",
  "a set that leaves out a selected key",
] as const;

/**
 * What grouping-set-rows-pglite.test.ts must reach with a correlated subquery over a view that has
 * a random column, which the subquery does not read.
 */
export const GROUPING_SET_VIEW_CONDITIONS = [
  "EXISTS",
  "NOT EXISTS",
  "IN",
  "NOT IN",
  "ANY",
  "a count",
  "a maximum",
  "EXISTS beside an OR",
] as const;

export const GROUPING_SET_VIEW_READERS = [
  "plain rows",
  "GROUP BY",
  "one set",
  "several sets",
  "a CTE",
] as const;

export const GROUPING_SET_VIEW_REACH = [
  ...GROUPING_SET_VIEW_CONDITIONS,
  ...GROUPING_SET_VIEW_READERS,
  "a view of the view",
] as const;

/** The forms of concurrent-reads-generated.test.ts that must return rows beside other statements. */
export const CONCURRENT_READS_REACH = [
  "one key",
  "several keys",
  "a range of keys",
  "a second index",
  "a scan",
  "a join",
  "an old key",
  "an old key among others",
  "beside another",
] as const;

/** What fast-point-pglite.test.ts must reach across relational and multi-type fast-path histories. */
export const FAST_POINT_SUBQUERY_REACH = [
  "same-table subquery",
  "other-table subquery",
  "cold index",
  "warm index",
  "memory rows",
  "stored rows",
  "rolled-back DDL",
  "inside transaction",
  "IN",
  "ANY",
  "join",
  "LATERAL",
  "nested subquery",
  "CTE",
  "UNION",
  "write",
  "fast path rows",
  "fast path count",
  "fast path initPlan",
  "cardinality 21000",
] as const;

/** What grouping-set-subqueries-pglite.test.ts must reach. Each condition leaves out some rows. */
export const GROUPING_SET_SUBQUERY_CONDITIONS = [
  "a count",
  "a maximum by key",
  "a scalar of no outer row",
  "EXISTS",
  "NOT EXISTS",
  "IN",
  "NOT IN",
  "ANY",
  "ALL",
  "a subquery beside an OR",
  "a subquery in a CASE",
  "a subquery in a subquery",
] as const;

export const GROUPING_SET_SUBQUERY_PLACES = [
  "in WHERE",
  "in WHERE over a join",
  "in the ON of an inner join",
  "in the ON of an outer join",
  "in WHERE beside a full join",
  "in a derived table",
  "in a view",
  "in a CTE",
  "in a LATERAL subquery",
  "over an inner join with two conditions",
  "over an inner join that uses two columns",
] as const;

export const GROUPING_SET_SUBQUERY_READERS = [
  "a query",
  "a set operation",
  "a derived table with a filter",
  "an IN",
  "INSERT",
  "CREATE TABLE AS",
  "a live query",
] as const;

export const GROUPING_SET_SUBQUERY_REACH = [
  ...GROUPING_SET_SUBQUERY_CONDITIONS,
  ...GROUPING_SET_SUBQUERY_PLACES,
  ...GROUPING_SET_SUBQUERY_READERS,
  "one repeated output name",
  "names of the functions",
  "two conditions",
  "HAVING",
  "HAVING with a subquery",
  "ORDER BY and LIMIT",
  "FILTER",
  "a DISTINCT aggregate",
  "DISTINCT",
  "a window",
  "a scalar subquery in the SELECT list",
] as const;

/** Step-down (`smaller(runtime, sink)`) after `computeFirst` over wide Top-N & expanding plans (`stepdown-compute-first-pglite.test.ts`). Every state requires a counted step-down. */
export const STEPDOWN_COMPUTE_FIRST_REACH = [
  "subquery computed first, then stepped down on the same runtime",
  "late-sort step-down after computeFirst",
  "spooled step-down after computeFirst",
  "nested-topn scalar subquery",
  "ALL(ARRAY(subquery)) over wide Top-N",
  "string_agg subquery over wide Top-N",
  "ARRAY subquery in SELECT over wide Top-N",
  "two subqueries over wide Top-N",
  "materialized CTE self-join with subquery",
  "large ARRAY subquery at 80..100 MiB",
] as const;

/**
 * What index-key-subquery-pglite.test.ts must reach: subqueries' values computed before the plan
 * reserved its memory, values the reservation has no room for, and those the cap has none for.
 */
export const INDEX_KEY_SUBQUERY_REACH = [
  "wide value known before the reservation",
  "room for a wide key taken as growth",
  "a key larger than its workspace, with no memory free",
  "no room for the values",
] as const;

/**
 * What wide-list-pglite.test.ts must reach: deferred direct-wide JSON sort projections,
 * wide >16-column columnar sorts (varying-scale decimal, uuid, wide int64 interval),
 * exact microsecond timestamps, CASE varlen NULL preservation, and live updates across
 * all table states.
 */
export const WIDE_LIST_DEFERRED_SORT_REACH = [
  "state: recent",
  "state: stored",
  "state: mixed",
  "deferred JSON projection above sort",
  "non-direct wide input stays below sort",
  "carried wide input defers above sort",
  "order ties and NULLS FIRST/LAST",
  "microsecond timestamp parity",
  "JSON key order, numbers and UTF-8",
  "CASE NULL and non-NULL varlen branch",
  "throwing arithmetic JSON stays below sort LIMIT",
  "throwing cast JSON stays below sort LIMIT",
  "computed JSON key stays below sort LIMIT",
  "volatile JSON expression stays below sort",
  "stable JSON expression stays below sort",
  "LIMIT and OFFSET",
  "FETCH WITH TIES",
  "DISTINCT",
  "window function",
  "partially read cursor",
  "columnar sort with varying-scale decimal, int64 decimal, uuid, and wide int64 interval",
  "TIER_WIDE decimal fallback",
  "live query single-row update (joined + base)",
  "32 MiB cap wide result",
] as const;
