/**
 * PostgreSQL's table-level locks, as the owner uses them to answer a write that arrives while
 * another writer holds the turn (#69; lead ruling 2026-11-30): PostgreSQL resolves every name a
 * statement uses against the committed catalog when the statement arrives, locking each relation
 * it finds in a fixed order.
 *
 * - A name not visible then (missing, or created by a transaction that has not committed) is
 *   answered at once: 42P01, 42704, or the IF EXISTS skip. A name already taken is 42P07 at once,
 *   or the IF NOT EXISTS skip: PostgreSQL checks a new name against its catalog snapshot and
 *   locks no existing relation for it (heap_create_with_catalog, index_create).
 * - A visible relation whose lock conflicts with one another writer holds (or waits for, ahead in
 *   the lock queue) makes the statement wait; once the lock is granted, PostgreSQL resolves the
 *   rest again against the catalog that writer left (RangeVarGetRelidExtended).
 * - Otherwise the statement runs at once on the catalog it arrived to. next/ has one writer
 *   turn, so it still waits for the turn, and decides on it. A name it creates that another
 *   writer had already created, uncommitted, when it arrived is 23505 once that writer commits, as
 *   PostgreSQL's catalog unique index answers that race; a name that was free then, and that a
 *   writer ahead created only after it arrived, is decided on its turn (an IF NOT EXISTS skip, or
 *   42P07), as the serial order "the holder, then this one" decides it (#69 r10 review P1 2).
 *
 * Lock modes and conflicts: https://www.postgresql.org/docs/18/explicit-locking.html
 * (LOCKING-TABLES). The modes each statement takes, in order, are `lockSteps`'s.
 */
import { relationExists } from "../lower/ddl.js";
import { PlanningError } from "../lower/errors.js";
import { insertTargets } from "../lower/modify.js";
import { ownedSequenceName } from "../access/catalog-names.js";
import { parseAny, parseQuery } from "../lower/frontend.js";
import type { NativeStatement } from "../lower/statements.js";
import type { CompiledQuery } from "../../plan/model.js";
import type { CatalogView, ForeignKeyDef, TableDef } from "../access/catalog.js";
import type { TriggerEvent } from "../access/trigger-def.js";
import type { HolderStatement } from "../access/write-path.js";

export type LockMode =
  | "AccessShare"
  | "RowShare"
  | "RowExclusive"
  | "ShareUpdateExclusive"
  | "Share"
  | "ShareRowExclusive"
  | "Exclusive"
  | "AccessExclusive";

const ORDER: readonly LockMode[] = [
  "AccessShare",
  "RowShare",
  "RowExclusive",
  "ShareUpdateExclusive",
  "Share",
  "ShareRowExclusive",
  "Exclusive",
  "AccessExclusive",
];
/** PostgreSQL's conflict table (Table 13.2), by the modes' positions in `ORDER`. */
const CONFLICTS: ReadonlyArray<readonly number[]> = [
  [7],
  [6, 7],
  [4, 5, 6, 7],
  [3, 4, 5, 6, 7],
  [2, 3, 5, 6, 7],
  [2, 3, 4, 5, 6, 7],
  [1, 2, 3, 4, 5, 6, 7],
  [0, 1, 2, 3, 4, 5, 6, 7],
];

/** Whether a lock in mode `a` conflicts with one in mode `b` on the same relation. */
export function conflicts(a: LockMode, b: LockMode): boolean {
  return CONFLICTS[ORDER.indexOf(a)]?.includes(ORDER.indexOf(b)) === true;
}

/** One step of a statement's name resolution, in the order PostgreSQL takes it. */
export type LockStep =
  /** Looks `name` up as `of` and locks it in `mode` (a DROP's IF EXISTS skips a missing one). */
  | {
      readonly kind: "relation";
      readonly name: string;
      readonly of: "table" | "view" | "sequence" | "index" | "source";
      readonly mode: LockMode;
      readonly ifExists?: true;
      /**
       * An INSERT's explicit target columns: PostgreSQL checks them once it holds the target's
       * lock, before it analyses the query or values that supply them (transformInsertStmt), so
       * a missing or repeated one is its answer then (#69 r19 review P1-1).
       */
      readonly insertColumns?: readonly string[];
      /**
       * The row events a write of the table fires: its triggers' statements lock their targets
       * RowExclusive as they run (#69 r7 review P2: a holder's INSERT whose trigger updates another
       * table held that table too, and a CREATE INDEX on it behind the holder answered at once).
       */
      readonly fires?: readonly TriggerEvent[];
      /**
       * An UPDATE, DELETE or MERGE: it locks the existing rows it changes. A locking read (FOR
       * UPDATE, NO KEY UPDATE or SHARE) locks the rows it reads.
       */
      readonly locksRows?: true;
      /** A FOR KEY SHARE read: it key-share locks the rows it reads (`LockSet.keyShares`). */
      readonly sharesKeys?: true;
      /** A FOR UPDATE read: the rows it locks block a FOR KEY SHARE (`LockSet.keyLocks`). */
      readonly locksKeys?: true;
      /**
       * The columns an UPDATE (or an upsert's DO UPDATE) assigns; absent, every column. A foreign
       * key's implicit work follows them: the child's check only when its key columns change, the
       * parent's action only when its referenced key does (#69 r9 review finding 5).
       */
      readonly sets?: readonly string[];
    }
  /** Checks a new relation's name against the catalog, locking nothing. */
  | { readonly kind: "create"; readonly name: string; readonly ifNotExists?: true }
  /** CREATE OR REPLACE: locks an existing relation of that name (AccessExclusive), else creates. */
  | { readonly kind: "replace"; readonly name: string }
  /**
   * `DROP TRIGGER name`: next/'s form names no table; it is PostgreSQL's `DROP TRIGGER name ON
   * t` for the table the trigger is on, which locks t AccessShare to look the trigger up
   * (get_object_address_relobject), then AccessExclusive to drop it.
   */
  | { readonly kind: "trigger"; readonly name: string }
  /**
   * DROP COLUMN: each view and index that depends on the column; DROP TABLE and DROP VIEW (no
   * `column`): each view that depends on the relation (`of`). Locked AccessExclusive and checked
   * again (findDependentObjects; #69 r7 review P2: a DROP TABLE behind a writer dropping its
   * dependent view answered 2BP01 at once, where PostgreSQL waits and then drops it).
   */
  | {
      readonly kind: "dependents";
      readonly table: string;
      readonly column?: string;
      readonly of?: "table" | "view";
    };

const ALL_EVENTS: readonly TriggerEvent[] = ["insert", "update", "delete"];

/**
 * What a write of table `tableId` firing `events` locks through its triggers (from `catalogs`,
 * each trigger once): each trigger statement's target RowExclusive, and what that write fires in
 * turn.
 */
function firedLocks(
  tableId: number,
  events: readonly TriggerEvent[],
  catalogs: readonly CatalogView[],
  /** Collects the tables whose rows the triggers' UPDATEs and DELETEs lock. */
  rowLocks?: Set<Key>,
  /** Collects the parents whose referenced rows its foreign-key checks lock FOR KEY SHARE. */
  keyShares?: Set<Key>,
  /** The columns the write of `tableId` assigns (`LockStep.sets`); absent, every column. */
  sets?: readonly string[],
  /** Collects the tables whose rows its triggers' and actions' writes lock FOR UPDATE, which a
   * FOR KEY SHARE blocks: a DELETE's, an ON DELETE CASCADE's, and an UPDATE's of a key column
   * (`changesKey`). A non-key UPDATE's FOR NO KEY UPDATE does not block it (#69 r12 review P2). */
  keyLocks?: Set<Key>,
  /** Collects the children whose rows a parent-side NO ACTION or RESTRICT check reads FOR KEY
   * SHARE (ri_triggers.c RI_FKey_noaction_del: `SELECT 1 FROM child … FOR KEY SHARE`). */
  parentChecks?: Set<Key>,
): Resolved[] {
  const out: Resolved[] = [];
  const seen = new Set<string>();
  const visit = (table: number, fired: readonly TriggerEvent[], columns?: readonly string[]) => {
    for (const event of fired) {
      const at = JSON.stringify([table, event, columns ?? null]);
      if (seen.has(at)) continue;
      seen.add(at);
      const triggers = new Set(
        catalogs.flatMap((c) => c.triggers.filter((t) => t.tableId === table && t.event === event)),
      );
      for (const trigger of triggers)
        for (const body of trigger.statements) {
          const target = body.targetTableId;
          // An UPDATE body assigns its columns (`assignedColumnIds`), as a statement's `sets`.
          const assigned =
            body.kind === "update"
              ? columnNames(
                  catalogs.map((c) => c.table(target)).find((def) => def !== undefined),
                  body.assignedColumnIds,
                )
              : undefined;
          out.push({ key: `t${String(target)}`, mode: "RowExclusive" });
          // The tables its predicates' subqueries read (review r17: a write whose trigger reads
          // a table a waiting writer changes passed it, and read A's commit without the waiter's).
          for (const step of lockSteps(body.sql) ?? [])
            if (step.kind === "relation" && step.of === "source")
              for (const c of catalogs) {
                const read = c.tableByName(step.name);
                if (read === undefined) continue;
                out.push({ key: `t${String(read.id)}`, mode: "AccessShare" });
                break;
              }
          if (body.kind !== "insert") {
            rowLocks?.add(`t${String(target)}`);
            if (catalogs.some((c) => changesKey(target, { fires: [body.kind], sets: assigned }, c)))
              keyLocks?.add(`t${String(target)}`);
          }
          visit(target, [body.kind], assigned);
        }
      // Its foreign keys' implicit work (#69 r8 review P2 7: only explicit triggers counted). A
      // row it inserts, or updates in its key columns, checks its parent's key FOR KEY SHARE:
      // RowShare on the parent, and the referenced rows key-share locked (#69 r9 review finding
      // 4: a parent's key UPDATE behind it ran at once and moved the key the child had checked).
      if (event !== "delete")
        for (const catalog of catalogs) {
          const def = catalog.table(table);
          for (const fk of def?.foreignKeys ?? []) {
            if (!fk.enforced) continue;
            if (event === "update" && !touches(columns, columnNames(def, fk.columnIds))) continue;
            out.push({ key: `t${String(fk.parentTableId)}`, mode: "RowShare" });
            keyShares?.add(`t${String(fk.parentTableId)}`);
          }
        }
      // A row it deletes, or updates in a referenced key, is checked in, or acted on in, each
      // child that references it: RowShare for the check, RowExclusive (and the child's own
      // triggers and keys) for CASCADE, SET NULL and SET DEFAULT. An UPDATE of other columns does
      // neither (#69 r9 review finding 5).
      if (event !== "insert")
        for (const catalog of catalogs)
          for (const child of catalog.tables)
            for (const fk of child.foreignKeys) {
              if (!fk.enforced || fk.parentTableId !== table) continue;
              if (event === "update" && !touches(columns, referencedNames(catalog, fk))) continue;
              const action = event === "delete" ? fk.onDelete : fk.onUpdate;
              if (action === "cascade" || action === "setNull" || action === "setDefault") {
                out.push({ key: `t${String(child.id)}`, mode: "RowExclusive" });
                rowLocks?.add(`t${String(child.id)}`);
                // ON DELETE CASCADE deletes the child's rows; the other actions update its
                // foreign-key columns, a key change only where a unique index has one.
                const write: TriggerEvent =
                  action === "cascade" && event === "delete" ? "delete" : "update";
                const assigned = write === "update" ? columnNames(child, fk.columnIds) : undefined;
                if (changesKey(child.id, { fires: [write], sets: assigned }, catalog))
                  keyLocks?.add(`t${String(child.id)}`);
                visit(child.id, [write], assigned);
              } else {
                out.push({ key: `t${String(child.id)}`, mode: "RowShare" });
                parentChecks?.add(`t${String(child.id)}`);
              }
            }
    }
  };
  visit(tableId, events, sets);
  return out;
}

/** Whether an UPDATE assigning `sets` (absent: every column) changes any of `columns`. */
const touches = (sets: readonly string[] | undefined, columns: readonly string[]): boolean =>
  sets === undefined || columns.some((column) => sets.includes(column));

/** The names of `table`'s columns with these ids. */
const columnNames = (table: TableDef | undefined, ids: readonly number[]): string[] =>
  ids.flatMap((id) => {
    const name = table?.columns.find((column) => column.id === id)?.name;
    return name === undefined ? [] : [name];
  });

/** The parent key columns a foreign key references (its parent index's columns). */
const referencedNames = (catalog: CatalogView, fk: ForeignKeyDef): string[] => {
  const parent = catalog.table(fk.parentTableId);
  const index = parent?.indexes.find((candidate) => candidate.id === fk.parentIndexId);
  return columnNames(parent, index?.columnIds ?? []);
};

/**
 * Whether a DELETE or UPDATE of `tableId` assigning `sets` takes FOR UPDATE on its rows, which a
 * FOR KEY SHARE lock blocks: a DELETE, or an UPDATE that changes a column of a unique index
 * (PostgreSQL's key columns, heap_update's INDEX_ATTR_BITMAP_KEY, compared by value in
 * HeapDetermineColumnsInfo). Then it waits for the rows the holder key-share locked, by a foreign
 * key's check or a FOR KEY SHARE read. A stored generated column changes when the UPDATE assigns a
 * column it is computed from (nodeModifyTable.c ExecInitGenerated recomputes those for an UPDATE),
 * so it counts as assigned then (#69 r13 review P2: a trigger's UPDATE of n moved a unique
 * `k GENERATED ALWAYS AS (n * 2)`, and a child's check behind it ran first).
 */
function changesKey(
  tableId: number,
  step: {
    readonly fires?: readonly TriggerEvent[];
    readonly sets?: readonly string[] | undefined;
  },
  catalog: CatalogView,
): boolean {
  if (step.fires?.includes("delete") === true) return true;
  if (step.fires?.includes("update") !== true) return false;
  const table = catalog.table(tableId);
  if (table === undefined) return false;
  const sets = withGenerated(table, step.sets);
  return table.indexes.some(
    (index) => index.unique && touches(sets, columnNames(table, index.columnIds)),
  );
}

/** `sets` with every stored generated column computed from one of them (its dependencies unknown:
 * counted), as an UPDATE assigning `sets` recomputes them. */
function withGenerated(
  table: TableDef,
  sets: readonly string[] | undefined,
): readonly string[] | undefined {
  if (sets === undefined) return undefined;
  const assigned = new Set(
    table.columns.filter((column) => sets.includes(column.name)).map((column) => column.id),
  );
  const generated = table.columns.filter(
    (column) =>
      column.generatedSql !== null &&
      (column.generatedDependencies?.columnIds.some((id) => assigned.has(id)) ?? true),
  );
  return generated.length === 0 ? sets : [...sets, ...generated.map((column) => column.name)];
}

/** The table id a resolved target lock names (`t12`), or null. */
const tableIdOf = (resolved: readonly Resolved[] | null): number | null => {
  const key = resolved?.[0]?.key;
  return key?.startsWith("t") === true ? Number(key.slice(1)) : null;
};

/**
 * The relations a parsed query reads (FROM, JOIN, subqueries), in the order they appear, at any
 * depth: every one takes part in ordering (#69 r18 review P1-2: a walk that stopped at depth 65
 * dropped a trigger body's source behind 64 nested ORs). Iterative, so no depth meets the stack.
 */
function querySources(root: unknown, into: Set<string>): void {
  // Each node with the recursive CTE references in scope where it sits.
  const pending: Array<readonly [unknown, ReadonlySet<string>]> = [[root, new Set()]];
  while (pending.length > 0) {
    const [node, recursion] = pending.pop() ?? [];
    if (node === null || typeof node !== "object" || recursion === undefined) continue;
    const record = node as Record<string, unknown>;
    const table = record.table;
    // The parser's one-row source of a SELECT without FROM (`noFrom`) is no relation: PostgreSQL
    // looks nothing up for it, and a later real source is still locked (#69 r7 review P1 3: taken
    // as a missing relation, it ended the walk, so a competing CREATE OR REPLACE VIEW replaced the
    // holder's view). Nor is a VALUES list or generate_series in FROM (`union`, `recursive`), or a
    // recursive CTE's reference to itself inside it: the walk reaches what they read below. Each
    // is told by its structure, not its name: a real table named "(dual)" is a source like any
    // other (#69 r19 review P2-2).
    if (
      typeof table === "string" &&
      typeof record.alias === "string" &&
      record.derived === undefined &&
      record.union === undefined &&
      record.recursive === undefined &&
      record.noFrom !== true &&
      !recursion.has(table)
    )
      into.add(table);
    const reference = (record.recursive as { reference?: unknown } | undefined)?.reference;
    const scope = typeof reference === "string" ? new Set([...recursion, reference]) : recursion;
    // LIFO in reverse property order preserves the arrival walk's order without truncating it.
    const entries = Object.entries(record);
    for (let i = entries.length - 1; i >= 0; i--) {
      const [key, value] = entries[i] ?? [];
      if (key !== "table" && value !== null && typeof value === "object")
        pending.push([value, scope]);
    }
  }
}

const sourcesOf = (node: unknown): Array<Extract<LockStep, { kind: "relation" }>> => {
  const names = new Set<string>();
  querySources(node, names);
  return Array.from(names, (name) => ({
    kind: "relation",
    name,
    of: "source",
    mode: "AccessShare",
  }));
};

const sqlSources = (sql: string | undefined): LockStep[] => {
  if (sql === undefined) return [];
  try {
    return sourcesOf(parseQuery(sql));
  } catch {
    return [];
  }
};

/**
 * The lock steps of a write or DDL statement, in PostgreSQL's order, or null for a statement
 * that does not parse or takes no lock a writer would wait on (a query, SET, a transaction
 * control statement). PostgreSQL locks a DML target before it analyses its sources
 * (transformInsertStmt and the like); CREATE TABLE AS and CREATE VIEW analyse their query
 * before they check their name (transformCreateTableAsStmt, DefineView); CREATE INDEX locks its
 * table first (DefineIndex).
 */
/** How many statement parses the lock bookkeeping has asked for, a cached one too: it is linear
 * in the holder's statements (testing/holder-lock-work.test.ts, #69 r9 review finding 8). */
export const lockStepCounts = {
  parsed: 0,
  /** Queued writers counted into an arrival's view of the queue (`QueuedIndex`). */
  queued: 0,
};

/**
 * What the lock bookkeeping takes from a text, which depends on the text only: its lock steps as
 * an arriving write (`lockSteps`), and as a holder's statement (`parseHolderStatement`).
 */
interface TextLocks {
  readonly steps: readonly LockStep[] | null;
  readonly holder: ParsedHolderStatement;
}

/**
 * The recent texts' locks. A waiter's text is asked for by its arrival decision, by the lock set
 * each writer arriving behind it sees (again after each commit), and when it is decided again;
 * parsed once (#69 r13 review P3: contendedFk's arrival decisions cost 2.8%, mostly `parseAny`).
 *
 * It is shared by every database in the process, so no database's governor can be charged for
 * it, and it keeps only what it derives, not the parse: names and lock modes, a few objects for
 * each relation a text names (#69 r15 review P3: kept whole, the parses of 16 SELECTs of 4,096
 * characters of one-digit columns took 7.6 MB, about 115 bytes a character; what is derived from
 * them, under 0.1 MB). It is bounded by size too: a text is kept only when at most
 * `PARSE_KEPT_CHARS` long, and the kept texts total at most `PARSES_KEPT_CHARS`. Keep one
 * source step per distinct name in a query, not per occurrence in its expanded CTEs. The
 * heap allowance for the measured shapes (including locking reads) is 3.5 MB, engine-dependent.
 * A longer text, a bulk INSERT, is parsed again each time it is asked for (#69 r14 review P2: by
 * count alone, 128 INSERTs of 2,000 rows kept 237 MB outside the bound engine/memory.mdx
 * promises).
 */
const PARSES = new Map<string, TextLocks>();
const PARSES_KEPT = 128;
export const PARSE_KEPT_CHARS = 4096;
const PARSES_KEPT_CHARS = 64 * 1024;
let parsesChars = 0;

function textLocks(text: string): TextLocks {
  lockStepCounts.parsed++;
  let locks = PARSES.get(text);
  if (locks !== undefined) return locks;
  locks = deriveLocks(text);
  if (text.length > PARSE_KEPT_CHARS) return locks;
  while (PARSES.size >= PARSES_KEPT || parsesChars + text.length > PARSES_KEPT_CHARS) {
    const oldest = PARSES.keys().next().value ?? "";
    PARSES.delete(oldest);
    parsesChars -= oldest.length;
  }
  PARSES.set(text, locks);
  parsesChars += text.length;
  return locks;
}

export function lockSteps(text: string): readonly LockStep[] | null {
  return textLocks(text).steps;
}

/**
 * What a query the holder ran locks: AccessShare on each relation it reads, held to its
 * transaction's end, which an ALTER or DROP waits for (#69 r9 review finding 6: the holder's
 * reads were not counted, so a DDL behind them resolved on arrival and kept an answer PostgreSQL
 * gives only after the holder).
 */
function readSteps(query: CompiledQuery): readonly LockStep[] {
  try {
    const strength = query.rowLocking;
    if (strength === undefined) return sourcesOf(query);
    // A locking read (FOR UPDATE, NO KEY UPDATE, SHARE, KEY SHARE) takes RowShare on what it reads
    // and locks the rows it returns until its transaction ends: an UPDATE or DELETE of them waits
    // (#69 r10 review P2: counted as a plain read, a key UPDATE behind it ran first and took the
    // key a later INSERT PostgreSQL ran at once took). By table, as `rowLocks` is
    // (`ROW_LOCKS_BY_TABLE`); FOR KEY SHARE blocks only a DELETE or a key change, as a foreign
    // key's check does (`keyShares`). FOR UPDATE also blocks a foreign key's FOR KEY SHARE check
    // (`keyLocks`; #69 r11 review P2: a child INSERT ran at once and passed a parent DELETE).
    return sourcesOf(query).map((step): LockStep => ({
      ...step,
      mode: "RowShare",
      ...(strength === "KEY SHARE" ? { sharesKeys: true as const } : { locksRows: true as const }),
      ...(strength === "UPDATE" ? { locksKeys: true as const } : {}),
    }));
  } catch {
    return [];
  }
}

function statementSteps(statement: NativeStatement): readonly LockStep[] | null {
  const target = (
    name: string,
    mode: LockMode,
    fires?: readonly TriggerEvent[],
    sets?: readonly string[],
    insertColumns?: readonly string[],
  ): Extract<LockStep, { kind: "relation" }> => ({
    kind: "relation",
    name,
    of: "table",
    mode,
    ...(insertColumns !== undefined ? { insertColumns } : {}),
    ...(fires === undefined ? {} : { fires }),
    ...(fires?.some((event) => event !== "insert") === true ? { locksRows: true as const } : {}),
    ...(sets === undefined ? {} : { sets }),
  });
  switch (statement.kind) {
    case "insert":
      // ON CONFLICT DO UPDATE updates the row it conflicts with: its update triggers fire, and it
      // locks that row as an UPDATE does (#69 r8 review P2 7: counted as a plain INSERT, a later
      // UPDATE of the same row ran ahead of a waiting INSERT and took the key).
      return [
        target(
          statement.table,
          "RowExclusive",
          statement.onConflict !== undefined && statement.onConflict.action !== "nothing"
            ? ["insert", "update"]
            : ["insert"],
          statement.onConflict?.action === "update"
            ? (statement.onConflict.assignments ?? []).map((assignment) => assignment.column)
            : undefined,
          statement.columns.length > 0 ? statement.columns : undefined,
        ),
        ...sourcesOf(statement.query),
      ];
    case "update":
      return [
        target(
          statement.table,
          "RowExclusive",
          ["update"],
          statement.assignments.map((assignment) => assignment.column),
        ),
        ...sourcesOf([statement.from, statement.assignments, statement.predicates]),
      ];
    case "delete":
      return [
        statement.truncate === true
          ? target(statement.table, "AccessExclusive")
          : target(statement.table, "RowExclusive", ["delete"]),
        ...sourcesOf([statement.from, statement.predicates]),
      ];
    case "merge":
      return [
        target(statement.table, "RowExclusive", ALL_EVENTS),
        ...(statement.source.table === undefined
          ? sqlSources(statement.source.sql)
          : [
              {
                kind: "relation",
                name: statement.source.table,
                of: "source",
                mode: "AccessShare",
              } as const,
            ]),
      ];
    case "create-table":
      return [
        {
          kind: "create",
          name: statement.table,
          ...(statement.ifNotExists === true ? { ifNotExists: true as const } : {}),
        },
        ...(statement.foreignKeys ?? []).map((fk) => target(fk.parentTable, "ShareRowExclusive")),
      ];
    case "create-table-as":
      return [
        ...sourcesOf(statement.query),
        {
          kind: "create",
          name: statement.table,
          ...(statement.ifNotExists === true ? { ifNotExists: true as const } : {}),
        },
      ];
    case "create-view":
      return [
        ...sqlSources(statement.sql),
        statement.orReplace === true
          ? { kind: "replace", name: statement.view }
          : { kind: "create", name: statement.view },
      ];
    case "create-index":
      return [
        target(statement.table, "Share"),
        {
          kind: "create",
          name: statement.index,
          ...(statement.ifNotExists === true ? { ifNotExists: true as const } : {}),
        },
      ];
    case "create-sequence":
      return [{ kind: "create", name: statement.name }];
    case "create-trigger":
      return [target(statement.table, "ShareRowExclusive")];
    case "drop-table":
      return [
        {
          kind: "relation",
          name: statement.table,
          of: "table",
          mode: "AccessExclusive",
          ...(statement.ifExists === true ? { ifExists: true as const } : {}),
        },
        { kind: "dependents", table: statement.table, of: "table" },
      ];
    case "drop-view":
      return [
        {
          kind: "relation",
          name: statement.view,
          of: "view",
          mode: "AccessExclusive",
          ...(statement.ifExists === true ? { ifExists: true as const } : {}),
        },
        { kind: "dependents", table: statement.view, of: "view" },
      ];
    case "drop-sequence":
      return [
        {
          kind: "relation",
          name: statement.name,
          of: "sequence",
          mode: "AccessExclusive",
          ...(statement.ifExists === true ? { ifExists: true as const } : {}),
        },
      ];
    case "drop-index":
      return [
        {
          kind: "relation",
          name: statement.index,
          of: "index",
          mode: "AccessExclusive",
          ...(statement.ifExists === true ? { ifExists: true as const } : {}),
        },
      ];
    case "drop-trigger":
      return [{ kind: "trigger", name: statement.name }];
    case "add-column":
    case "rename-column":
      return [target(statement.table, "AccessExclusive")];
    case "drop-column":
      return [
        target(statement.table, "AccessExclusive"),
        { kind: "dependents", table: statement.table, column: statement.column },
      ];
    case "create-enum":
    case "drop-type":
      return [];
    case "select":
    case "set":
    case "show":
    case "transaction":
      return null;
  }
}

/** A relation as locks name it: `t`, `v`, `s`, `i` and its catalog id. */
type Key = string;
/** What a writer locks: its modes per relation, and the relation names it creates. */
export interface LockSet {
  readonly modes: ReadonlyMap<Key, readonly LockMode[]>;
  /**
   * The relation names its statements create (CREATE, CREATE OR REPLACE), claimed before its
   * catalog has them. A name it only looked up, as a DROP … IF EXISTS of a missing one does, is
   * not one (#69 r11 review P1: counted, a later creator of it was refused 23505).
   */
  readonly creates: ReadonlySet<string>;
  /** The relation names it may change the catalog object of (creates, drops, alters: a lock
   * from ShareUpdateExclusive up); one that only reads or writes rows changes none. */
  readonly changes: ReadonlySet<string>;
  /** Triggers it creates, by name, with the table each is on. */
  readonly triggers: ReadonlyMap<string, string>;
  /** Tables whose existing rows it may hold locks on (it updated or deleted rows there). */
  readonly rowLocks: ReadonlySet<Key>;
  /** Parents whose referenced rows its foreign-key checks lock FOR KEY SHARE (`firedLocks`). */
  readonly keyShares: ReadonlySet<Key>;
  /**
   * Tables whose rows it may lock FOR UPDATE (PostgreSQL 18 Table 13.3: the one row lock a FOR KEY
   * SHARE conflicts with): it deleted rows there, updated a key column (`changesKey`), or read
   * them FOR UPDATE. A waiter's foreign-key check of such a parent waits for them (#69 r11 review
   * P2: counted as RowShare only, a child INSERT ran at once ahead of a parent DELETE waiting).
   */
  readonly keyLocks: ReadonlySet<Key>;
  /**
   * The sequences its serial and identity columns own, with the name each took (in `changes`
   * too). The name depends on the names taken when it was chosen, the writers' ahead included
   * (`ownedNamesHold`), and is itself taken for the writers behind it (#69 r16 review P3: W0's
   * `a (b_c serial)` owns a_b_c_seq, so W1's `a_b (c serial)` owns a_b_c_seq1).
   */
  readonly owned: ReadonlyArray<{
    readonly table: string;
    readonly column: string;
    readonly name: string;
  }>;
}

/** Modes that only read or write rows: they change no catalog object. */
const ROW_MODES: ReadonlySet<LockMode> = new Set(["AccessShare", "RowShare", "RowExclusive"]);

interface Resolved {
  readonly key: Key;
  readonly mode: LockMode;
}

/** `step`'s locks resolved against `catalog`, or null when its name is not found there. */
function resolve(
  step: LockStep,
  catalog: CatalogView,
  holder: CatalogView | null,
  holderLocks: LockSet | null = null,
): readonly Resolved[] | null {
  switch (step.kind) {
    case "relation": {
      const table = () => catalog.tableByName(step.name);
      const view = () => catalog.views.find((v) => v.name === step.name);
      switch (step.of) {
        case "table": {
          const found = table();
          return found === undefined ? null : [{ key: `t${String(found.id)}`, mode: step.mode }];
        }
        case "view": {
          const found = view();
          return found === undefined ? null : [{ key: `v${String(found.id)}`, mode: step.mode }];
        }
        case "sequence": {
          const found = catalog.sequences.find((s) => s.name === step.name);
          return found === undefined ? null : [{ key: `s${String(found.id)}`, mode: step.mode }];
        }
        case "index": {
          // DROP INDEX locks the index's table first, in the same mode (RemoveRelations).
          for (const t of catalog.tables) {
            const index = t.indexes.find((i) => i.name === step.name);
            if (index !== undefined)
              return [
                { key: `t${String(t.id)}`, mode: step.mode },
                { key: `i${String(index.id)}`, mode: step.mode },
              ];
          }
          return null;
        }
        case "source": {
          const found = table();
          if (found !== undefined) return [{ key: `t${String(found.id)}`, mode: step.mode }];
          const v = view();
          if (v === undefined) return null;
          // The rewriter locks a view's own sources in the same mode.
          return [
            { key: `v${String(v.id)}`, mode: step.mode },
            ...(v.dependencies ?? []).map((d) => ({
              key: `${d.kind === "table" ? "t" : d.kind === "view" ? "v" : "s"}${String(d.objectId)}`,
              mode: step.mode,
            })),
          ];
        }
      }
      return null;
    }
    case "replace": {
      // Any relation of the name, locked before its kind is checked (DefineVirtualRelation): a
      // sequence or an index there is 42809 once the lock is granted, unless its holder dropped
      // it (#69 r7 review P2: only tables and views were looked up, so B answered at once).
      const table = catalog.tableByName(step.name);
      if (table !== undefined) return [{ key: `t${String(table.id)}`, mode: "AccessExclusive" }];
      const view = catalog.views.find((v) => v.name === step.name);
      if (view !== undefined) return [{ key: `v${String(view.id)}`, mode: "AccessExclusive" }];
      const sequence = catalog.sequences.find((q) => q.name === step.name);
      if (sequence !== undefined)
        return [{ key: `s${String(sequence.id)}`, mode: "AccessExclusive" }];
      for (const t of catalog.tables) {
        const index = t.indexes.find((i) => i.name === step.name);
        if (index !== undefined) return [{ key: `i${String(index.id)}`, mode: "AccessExclusive" }];
      }
      return null;
    }
    case "trigger": {
      const trigger =
        catalog.triggers.find((t) => t.name === step.name) ??
        // Not committed: the table the turn holder put it on, which its `ON t` would name.
        holder?.triggers.find((t) => t.name === step.name);
      if (trigger === undefined) {
        // Not created yet: the turn holder's statement that will (it holds the turn, in begin()'s
        // stall or running): its table is the one PostgreSQL's `ON t` names.
        const table = holderLocks?.triggers.get(step.name);
        const found = table === undefined ? undefined : catalog.tableByName(table);
        return found === undefined ? null : [{ key: `t${String(found.id)}`, mode: "AccessShare" }];
      }
      const key = `t${String(trigger.tableId)}`;
      return catalog.triggers.includes(trigger)
        ? [
            { key, mode: "AccessShare" },
            { key, mode: "AccessExclusive" },
          ]
        : [{ key, mode: "AccessShare" }];
    }
    case "dependents": {
      if (step.of === "view" || (step.column === undefined && step.of !== undefined)) {
        // The views on a dropped table or view (no column).
        const base =
          step.of === "view"
            ? catalog.views.find((v) => v.name === step.table)
            : catalog.tableByName(step.table);
        if (base === undefined) return [];
        const kind = step.of === "view" ? "view" : "table";
        return catalog.views
          .filter((v) => v.dependencies?.some((d) => d.kind === kind && d.objectId === base.id))
          .map((v) => ({ key: `v${String(v.id)}`, mode: "AccessExclusive" as const }));
      }
      const table = catalog.tableByName(step.table);
      const column = table?.columns.find((c) => c.name === step.column);
      if (table === undefined || column === undefined) return [];
      const views = catalog.views.filter((v) =>
        v.dependencies?.some(
          (d) => d.kind === "table" && d.objectId === table.id && d.columnIds.includes(column.id),
        ),
      );
      const indexes = table.indexes.filter((i) => i.columnIds.includes(column.id));
      return [
        ...views.map((v) => ({ key: `v${String(v.id)}`, mode: "AccessExclusive" as const })),
        ...indexes.map((i) => ({ key: `i${String(i.id)}`, mode: "AccessExclusive" as const })),
      ];
    }
    case "create":
      return [];
  }
}

const stepName = (step: LockStep): string => (step.kind === "dependents" ? step.table : step.name);

/**
 * What a writer's statements lock, resolved against the committed catalog and against its own
 * (the turn holder's, its uncommitted changes included): a relation it dropped or replaced is
 * found in the first, one it created only in the second.
 */
/** What a holder statement's text parses to: its lock steps, and the trigger it creates. */
export interface ParsedHolderStatement {
  readonly steps: readonly LockStep[];
  readonly trigger: { readonly name: string; readonly table: string } | null;
  /** It creates or drops a type or a sequence (`UNNAMED_CHANGE`). */
  readonly unnamed?: true;
  /** The serial or identity columns of the table it creates: each owns a sequence it creates. */
  readonly owned?: ReadonlyArray<{ readonly table: string; readonly column: string }>;
}

/**
 * What `LockSet.changes` holds for a writer that created or dropped a type or a sequence: a later
 * statement names these with no lock step (a cast's type, `nextval('s')`'s string), so a writer
 * ahead that ran at once is not seen by its steps. Not a relation name (#69 r12 review P2).
 */
const UNNAMED_CHANGE = "\u0000type or sequence";

/**
 * A holder statement's parse, made once (#69 r13 review P3: a text pre-filter before the parse
 * missed a leading comment, which the lexer skips): its lock steps, or a query's read steps.
 */
function parseHolderStatement(text: string): ParsedHolderStatement {
  return textLocks(text).holder;
}

const NO_LOCKS: TextLocks = { steps: null, holder: { steps: [], trigger: null } };

function deriveLocks(text: string): TextLocks {
  let parsed: ReturnType<typeof parseAny>;
  try {
    parsed = parseAny(text);
  } catch {
    return NO_LOCKS;
  }
  if ("query" in parsed)
    return { steps: null, holder: { steps: readSteps(parsed.query), trigger: null } };
  const statement = parsed.statement;
  const steps = statementSteps(statement);
  // A query `parseAny` did not see as one (a comment before it) is compiled as a statement.
  if (statement.kind === "select") {
    try {
      return { steps, holder: { steps: readSteps(parseQuery(statement.sql)), trigger: null } };
    } catch {
      return { steps, holder: { steps: [], trigger: null } };
    }
  }
  // (next/'s ADD COLUMN … serial creates no sequence: filed with the lead, outside #69.)
  const owns =
    statement.kind === "create-table" &&
    statement.columns.some((column) => column.defaultValue?.kind === "autoincrement");
  return {
    steps,
    holder: {
      steps: steps ?? [],
      trigger:
        statement.kind === "create-trigger"
          ? { name: statement.trigger.name, table: statement.table }
          : null,
      ...(owns ||
      statement.kind === "create-enum" ||
      statement.kind === "drop-type" ||
      statement.kind === "create-sequence" ||
      statement.kind === "drop-sequence"
        ? { unnamed: true as const }
        : {}),
      ...(owns
        ? {
            owned: statement.columns
              .filter((column) => column.defaultValue?.kind === "autoincrement")
              .map((column) => ({ table: statement.table, column: column.name })),
          }
        : {}),
    },
  };
}

/**
 * The holder's lock set, built statement by statement (#69 r9 review finding 8: rebuilt from every
 * saved statement on each new one, a long transaction cost N(N+1)/2 parses). `add` takes the
 * statements past those it has seen: the same array, grown. A savepoint's rollback replaces the
 * array (write/transaction.ts), so its caller starts a new builder then. When only a catalog
 * changed (the holder's DDL changes its own), its caller starts a new builder over the same
 * array and passes `parsed` on: each statement is parsed once, and only resolved again (#69 r10
 * review P2: re-parsed after every DDL, N CREATEs cost N(N+1)/2 parses).
 */
export class LockSetBuilder {
  readonly set: LockSet;
  #seen = 0;
  readonly #step: (statement: HolderStatement, at: number) => void;
  constructor(
    readonly committed: CatalogView,
    readonly own: CatalogView | null,
    /** Each statement's parse, by its index in the array; shared by builders over that array. */
    readonly parsed: Array<ParsedHolderStatement | undefined> = [],
    /** Names the writers ahead of it in the queue create: taken when it holds the turn. */
    ahead: Names = new Set(),
  ) {
    const modes = new Map<Key, LockMode[]>();
    const creates = new Set<string>();
    const changes = new Set<string>();
    const triggers = new Map<string, string>();
    const rowLocks = new Set<Key>();
    const keyShares = new Set<Key>();
    const keyLocks = new Set<Key>();
    const add = (resolved: readonly Resolved[] | null) => {
      for (const { key, mode } of resolved ?? []) {
        const list = modes.get(key);
        if (list === undefined) modes.set(key, [mode]);
        else if (!list.includes(mode)) list.push(mode);
      }
    };
    // Its triggers' writes, from the committed catalog and its own (uncommitted triggers fire for it).
    const catalogs = own !== null && own !== committed ? [committed, own] : [committed];
    const addFired = (
      step: LockStep,
      resolved: readonly Resolved[] | null,
      catalog: CatalogView,
    ) => {
      if (step.kind !== "relation") return;
      const table = tableIdOf(resolved);
      if (table === null) return;
      if (step.locksRows === true) rowLocks.add(`t${String(table)}`);
      if (step.locksRows === true && (step.locksKeys === true || changesKey(table, step, catalog)))
        keyLocks.add(`t${String(table)}`);
      if (step.sharesKeys === true) keyShares.add(`t${String(table)}`);
      if (step.fires !== undefined)
        add(firedLocks(table, step.fires, catalogs, rowLocks, keyShares, step.sets, keyLocks));
    };
    const owned: Array<{ table: string; column: string; name: string }> = [];
    this.set = { modes, creates, changes, triggers, rowLocks, keyShares, keyLocks, owned };
    this.#step = (statement, at) => {
      if (typeof statement !== "string") {
        const step: LockStep = {
          kind: "relation",
          name: statement.writes,
          of: "table",
          mode: "RowExclusive",
          fires: ALL_EVENTS,
        };
        const resolved = resolve(step, committed, own);
        add(resolved);
        addFired(step, resolved, committed);
        return;
      }
      const parse = (parsed[at] ??= parseHolderStatement(statement));
      if (parse.trigger !== null) triggers.set(parse.trigger.name, parse.trigger.table);
      if (parse.unnamed === true) changes.add(UNNAMED_CHANGE);
      // The sequence a serial or identity column owns is not one of its steps: named as the
      // committed catalog names it (`ownedSequenceName`), a later `DROP SEQUENCE` of it waits
      // (#69 r13 review P3: answered 42P01 at once behind it; PostgreSQL waited and answered
      // 2BP01), and one of another name does not (#69 r14 review P3: one mark for any name). A
      // name a writer ahead of it creates is taken too, as on its turn (#69 r15 review: W0's
      // CREATE SEQUENCE t3_id_seq ahead, W1's serial t3 takes t3_id_seq1; W2's DROP of that
      // answered 42P01 at once, where PostgreSQL answered 2BP01).
      for (const { table, column } of parse.owned ?? []) {
        const name = ownedSequenceName(table, column, (n) => taken(committed, ahead, n));
        changes.add(name);
        owned.push({ table, column, name });
      }
      for (const step of parse.steps) {
        if (step.kind === "create" || step.kind === "replace") creates.add(step.name);
        if (step.kind !== "relation" || !ROW_MODES.has(step.mode)) changes.add(stepName(step));
        const resolved = resolve(step, committed, own);
        add(resolved);
        addFired(step, resolved, committed);
        if (own !== null && own !== committed) {
          const ownResolved = resolve(step, own, own);
          add(ownResolved);
          addFired(step, ownResolved, own);
        }
      }
    };
  }
  /** How many statements it has taken. */
  get seen(): number {
    return this.#seen;
  }
  /** Takes `statements` past those seen already. */
  add(statements: readonly HolderStatement[]): void {
    for (let i = this.#seen; i < statements.length; i++) {
      const statement = statements[i];
      if (statement !== undefined) this.#step(statement, i);
    }
    this.#seen = statements.length;
  }
}

/** Names taken by the writers ahead of one in the queue (`QueuedIndex.names`). */
export type Names = Pick<ReadonlySet<string>, "has">;

/** A name taken for a queued writer's owned sequence: committed, or created or owned ahead of it. */
function taken(committed: CatalogView, ahead: Names, name: string): boolean {
  return relationExists(committed, name) || ahead.has(name);
}

/**
 * Whether `locks`, built on `committed`, still holds with `ahead` taken ahead of it: only the
 * names of the sequences it owns depend on them, so a writer owning none always holds (#69 r16
 * review P3: a key of every name ahead, built for each queued writer, made arrival O(N^2)).
 */
export function ownedNamesHold(locks: LockSet, committed: CatalogView, ahead: Names): boolean {
  return locks.owned.every(
    ({ table, column, name }) =>
      ownedSequenceName(table, column, (n) => taken(committed, ahead, n)) === name,
  );
}

export function lockSet(
  statements: readonly HolderStatement[],
  committed: CatalogView,
  own: CatalogView | null,
  ahead?: Names,
): LockSet {
  const builder = new LockSetBuilder(committed, own, [], ahead);
  builder.add(statements);
  return builder.set;
}

/** A writer waiting for the turn, as a statement arriving behind it sees it. */
export interface QueuedLocks {
  readonly locks: LockSet;
  /** Names it created before it waited: their uncommitted catalog rows are its. */
  readonly creating: readonly string[];
  /** PostgreSQL would have run it when it arrived (it waited for no lock): its effects are part of
   * the catalog a later statement arrives to. */
  readonly ranAtOnce: boolean;
  /** Run at once, but held behind a writer waiting ahead (`ArrivalDecision.held`): it also
   * waits, with its locks, rows and keys, as one still waiting does. */
  readonly held?: boolean;
}

/** A multiset: how many writers in the queue have each value. */
class Counts<T> {
  readonly #counts = new Map<T, number>();
  add(value: T, by: number): void {
    const count = (this.#counts.get(value) ?? 0) + by;
    if (count === 0) this.#counts.delete(value);
    else this.#counts.set(value, count);
  }
  has(value: T): boolean {
    return this.#counts.has(value);
  }
  get size(): number {
    return this.#counts.size;
  }
  get values(): Iterable<T> {
    return this.#counts.keys();
  }
}

/**
 * The writers waiting for the turn, as a statement arriving behind them reads them
 * (`arrivalDecision`): each question it asks is whether any writer ahead has a lock or a name, so
 * they are kept counted as writers join and leave the queue, and an arrival costs its own steps,
 * not the queue's length (#69 r17: walking the queue, 1,000 waiting writers took 2.5× main's time
 * to queue).
 */
export class QueuedIndex {
  /** The writers, in queue order. */
  readonly writers: QueuedLocks[] = [];
  /** Of the writers PostgreSQL would have run at once: the names they change, the triggers they
   * create, and the relations they lock in a mode that changes them. */
  readonly #ranChanges = new Counts<string>();
  readonly #ranTriggers = new Counts<string>();
  readonly #ranAlters = new Counts<Key>();
  /** The same, of those of them held behind a writer waiting ahead (`QueuedLocks.held`). */
  readonly #heldChanges = new Counts<string>();
  readonly #heldTriggers = new Counts<string>();
  readonly #heldAlters = new Counts<Key>();
  /** Of the writers still waiting for a lock: the names they created, each relation's modes, and
   * their row locks, key locks and key shares. */
  readonly #creating = new Counts<string>();
  readonly #modes = new Map<Key, Counts<LockMode>>();
  readonly #rowLocks = new Counts<Key>();
  readonly #keyLocks = new Counts<Key>();
  readonly #keyShares = new Counts<Key>();
  /** Of every writer: the names it creates or its sequences own, taken for the writers behind it
   * (`LockSetBuilder`'s `ahead`). */
  readonly #names = new Counts<string>();
  /** How many writers own sequences: their names depend on the names taken ahead of them. */
  #owning = 0;

  /** The names the writers create or own (`LockSet.creates`, `LockSet.owned`). */
  get names(): Names {
    return this.#names;
  }

  /** Whether a writer behind may own a sequence named after those `w` takes (`ownedNamesHold`):
   * then `w` cannot leave without its names being chosen again. */
  namesDependOn(w: QueuedLocks): boolean {
    return this.#owning > 0 && (w.locks.creates.size > 0 || w.locks.owned.length > 0);
  }

  /** Joins `w` at the back of the queue. */
  push(w: QueuedLocks): void {
    lockStepCounts.queued++;
    this.writers.push(w);
    this.#count(w, 1);
  }

  /** Leaves the first `n` writers out (served). */
  shift(n: number): void {
    for (const w of this.writers.splice(0, n)) this.#count(w, -1);
  }

  #count({ locks, creating, ranAtOnce, held }: QueuedLocks, by: number): void {
    for (const name of locks.creates) this.#names.add(name, by);
    for (const { name } of locks.owned) this.#names.add(name, by);
    if (locks.owned.length > 0) this.#owning += by;
    if (ranAtOnce) {
      for (const name of locks.changes) this.#ranChanges.add(name, by);
      for (const name of locks.triggers.keys()) this.#ranTriggers.add(name, by);
      for (const [key, modes] of locks.modes)
        if (modes.some((m) => !ROW_MODES.has(m))) this.#ranAlters.add(key, by);
      if (held !== true) return;
      for (const name of locks.changes) this.#heldChanges.add(name, by);
      for (const name of locks.triggers.keys()) this.#heldTriggers.add(name, by);
      for (const [key, modes] of locks.modes)
        if (modes.some((m) => !ROW_MODES.has(m))) this.#heldAlters.add(key, by);
    }
    for (const name of creating) this.#creating.add(name, by);
    for (const [key, modes] of locks.modes) {
      let counts = this.#modes.get(key);
      if (counts === undefined) this.#modes.set(key, (counts = new Counts()));
      for (const mode of modes) counts.add(mode, by);
      if (counts.size === 0) this.#modes.delete(key);
    }
    for (const key of locks.rowLocks) this.#rowLocks.add(key, by);
    for (const key of locks.keyLocks) this.#keyLocks.add(key, by);
    for (const key of locks.keyShares) this.#keyShares.add(key, by);
  }

  /** A writer ahead that PostgreSQL ran changed `name` (or created the trigger `name`). */
  ranChanged(name: string, trigger: boolean): boolean {
    return this.#ranChanges.has(name) || (trigger && this.#ranTriggers.has(name));
  }
  /** Of them, one held behind a writer waiting ahead changed `name` (or created the trigger). */
  heldChanged(name: string, trigger: boolean): boolean {
    return this.#heldChanges.has(name) || (trigger && this.#heldTriggers.has(name));
  }
  heldAltered(key: Key): boolean {
    return this.#heldAlters.has(key);
  }
  /** A writer ahead that PostgreSQL ran locked `key` in a mode that changes it. */
  ranAltered(key: Key): boolean {
    return this.#ranAlters.has(key);
  }
  /** A writer waiting ahead created `name`. */
  creating(name: string): boolean {
    return this.#creating.has(name);
  }
  /** A writer waiting ahead locks `key` in a mode that conflicts with `mode`. */
  conflicts(key: Key, mode: LockMode): boolean {
    const modes = this.#modes.get(key);
    if (modes === undefined) return false;
    for (const m of modes.values) if (conflicts(mode, m)) return true;
    return false;
  }
  /** A writer waiting ahead locks `key`, in any mode or, with `write` false, RowExclusive. */
  locks(key: Key, write: boolean): boolean {
    const modes = this.#modes.get(key);
    return modes !== undefined && (write || modes.has("RowExclusive"));
  }
  rowLocks(key: Key): boolean {
    return this.#rowLocks.has(key);
  }
  keyLocks(key: Key): boolean {
    return this.#keyLocks.has(key);
  }
  keyShares(key: Key): boolean {
    return this.#keyShares.has(key);
  }
}

/**
 * How a write arriving while another writer holds the turn is answered (the header's rule):
 * - `final`: from the catalog it arrived to, at once (a name not visible, or one taken);
 * - `wait`: it waits for a lock, then resolves again on the catalog the writers ahead leave;
 * - `run`: PostgreSQL runs it at once on the catalog it arrived to.
 *
 * `created` are the names it creates before any wait (writers behind it read them). `racing` are
 * those another writer's uncommitted catalog row already held when it arrived: its insertion
 * blocks on that row, and taken once it holds the turn they are 23505. `ranAtOnce` says whether
 * PostgreSQL would run it without waiting for any writer's lock (only for writers ahead that
 * PostgreSQL would have run already). `analysed`: it waits only for the holder's row locks, its
 * relation locks granted, so PostgreSQL analysed it on arrival and an analysis error (42703) is its
 * answer at once (#69 r12: it waited for the turn and answered later).
 */
export type ArrivalDecision =
  | { readonly kind: "final" }
  | {
      readonly kind: "wait" | "run";
      readonly created: readonly string[];
      readonly racing: readonly string[];
      readonly ranAtOnce: boolean;
      readonly analysed?: true;
      /** PostgreSQL runs it at once, and next/ holds it behind a writer waiting ahead of it
       * (`behind`): served in that writer's order, it still counts as run for the catalog a
       * later statement arrives to (review r17: counted as not run, a DROP TABLE IF EXISTS of
       * the table its CREATE TABLE AS creates skipped at once, and the table stayed). */
      readonly held?: true;
      /** It waits for no lock: PostgreSQL granted its locks on arrival (it ran, or blocks on a
       * catalog row), and next/ resolves it again only after a writer ahead it ran at once
       * (`pending`), one it does not wait behind (`held`). Its place in the turn is that of one
       * blocked on a catalog row, not of one waiting for a lock (#69 r18: a pending CREATE INDEX
       * u, blocked on A's u, was served after a CREATE TABLE u that arrived later and was blocked
       * on it too). */
      readonly granted?: true;
    };

export const RUN_AT_ONCE: ArrivalDecision = {
  kind: "run",
  created: [],
  racing: [],
  ranAtOnce: true,
};

export function arrivalDecision(
  steps: readonly LockStep[] | null,
  committed: CatalogView,
  holderCatalog: CatalogView | null,
  holder: LockSet | null,
  queued: QueuedIndex,
): ArrivalDecision {
  // A statement that does not parse is answered at once, as PostgreSQL's parser answers it.
  if (steps === null) return { kind: "final" };
  const created: string[] = [],
    racing: string[] = [];
  // A writer ahead that PostgreSQL would have run already may have changed what this name is.
  // A trigger is named by itself, and a writer ahead that created it changed it too (#69 r7 review
  // P2: a queued CREATE TRIGGER recorded only its table, so a DROP TRIGGER behind it answered
  // 42704 at once and the trigger stayed).
  let held = false;
  // One held behind a writer waiting ahead has not run in next/: what depends on what it changed
  // is held behind it too (review r17).
  const ranBefore = (name: string, trigger = false) => {
    if (queued.heldChanged(name, trigger)) held = true;
    return queued.ranChanged(name, trigger);
  };
  let ranAtOnce = true;
  // An earlier step names what such a writer touched: the statement is resolved whole on its
  // turn, on the catalog the writers ahead and the holder left, its later steps too (#69 r9 review
  // P1 1: a name check kept from arrival, beside a query planned on its turn, judged two catalogs
  // no serial order has, and a CREATE … IF NOT EXISTS AS answered served without its table).
  let pending = false;
  // It waits for the holder's row locks only (its relation locks granted): decided after its
  // steps, any of which may still wait for a relation lock first.
  let rowWait = false;
  // It waits for a relation lock the holder or a writer waiting ahead holds or requested.
  let locked = false;
  // The rows it reaches, by table, compared with the waiters' ahead of it after its steps: its key
  // shares (its foreign keys' checks, a parent-side check), its row locks and key locks (its own
  // writes, its triggers' and actions'), and the tables it inserts into.
  const mine = {
    shares: new Set<Key>(),
    rows: new Set<Key>(),
    keys: new Set<Key>(),
    inserts: new Set<Key>(),
    /** Every table it locks, and whether it writes it (RowExclusive, its triggers' and actions' too). */
    tables: new Map<Key, boolean>(),
  };
  const wait = (): ArrivalDecision => ({
    kind: "wait",
    created,
    racing,
    ranAtOnce,
    ...(held ? { held: true as const } : {}),
    ...(locked || rowWait || held ? {} : { granted: true as const }),
  });
  for (const step of steps) {
    // Created by the turn holder or by a writer still waiting, uncommitted: PostgreSQL's catalog
    // insertion blocks on that writer's row, so this one does not finish at once either.
    const blockedCreate = (name: string) =>
      holder?.creates.has(name) === true ||
      (holderCatalog !== null && relationExists(holderCatalog, name)) ||
      queued.creating(name);
    if (step.kind === "create") {
      if (ranBefore(step.name)) {
        pending = true;
        continue;
      }
      if (relationExists(committed, step.name)) {
        if (!pending) return { kind: "final" };
        return wait();
      }
      if (blockedCreate(step.name)) {
        ranAtOnce = false;
        racing.push(step.name);
      }
      created.push(step.name);
      continue;
    }
    const name = stepName(step);
    if (ranBefore(name, step.kind === "trigger")) {
      pending = true;
      continue;
    }
    const resolved = resolve(step, committed, holderCatalog, holder);
    if (resolved === null) {
      const skip = step.kind === "relation" && step.ifExists === true;
      if (step.kind === "replace") {
        // A creation, as `create`'s: blocked on the holder's uncommitted row of the name, it has
        // not run, and changes nothing a later arrival sees (#69 r7 review P1 2: counted as run,
        // it made a later DROP IF EXISTS wait for it and then drop the holder's table).
        if (blockedCreate(step.name)) {
          ranAtOnce = false;
          racing.push(step.name);
        }
        created.push(step.name);
        continue;
      }
      if (step.kind === "dependents") continue;
      if (!pending) {
        if (skip) continue;
        return { kind: "final" };
      }
      return wait();
    }
    // An UPDATE, DELETE or MERGE of a table whose rows the turn holder updated or deleted waits
    // for its row locks, as PostgreSQL's does for a row the holder changed; Minnow does not know
    // which rows, so it waits for any (#69 r7 review P2: run at once, it took a unique key a later
    // INSERT PostgreSQL ran first took; `ROW_LOCKS_BY_TABLE` in testing/divergences.ts).
    // A DELETE, or an UPDATE of a key, of a table whose rows the holder's foreign-key checks or
    // FOR KEY SHARE reads key-share locked waits for those locks too (by table, as above; #69 r9
    // review finding 4: it ran at once and moved the key a child the holder inserted references).
    // A locking read's FOR UPDATE, NO KEY UPDATE or SHARE is a row lock (`rowLocks`).
    if (step.kind === "relation" && step.fires?.includes("insert") === true) {
      const table = tableIdOf(resolved);
      if (table !== null) mine.inserts.add(`t${String(table)}`);
    }
    if (step.kind === "relation" && step.locksRows === true) {
      const table = tableIdOf(resolved);
      const key = `t${String(table)}`;
      if (table !== null) {
        mine.rows.add(key);
        if (step.locksKeys === true || changesKey(table, step, holderCatalog ?? committed))
          mine.keys.add(key);
      }
      if (
        table !== null &&
        (holder?.rowLocks.has(key) === true ||
          (holder?.keyShares.has(key) === true &&
            changesKey(table, step, holderCatalog ?? committed)))
      ) {
        ranAtOnce = false;
        rowWait = true;
      }
    }
    // Its triggers' writes lock their targets as it runs (committed triggers fire for it), and its
    // foreign keys' work follows the columns it assigns, as the holder's does (#69 r10 review P2:
    // a non-key UPDATE of a child waited for a parent lock it never takes, and a DELETE behind it
    // went first).
    // A foreign-key check's FOR KEY SHARE of a parent's rows waits for the holder's FOR UPDATE
    // row locks there (`keyLocks`, by table as `ROW_LOCKS_BY_TABLE`), and then queues behind the
    // writers waiting ahead of it, as PostgreSQL's tuple lock queues it.
    const table = step.kind === "relation" && step.fires !== undefined ? tableIdOf(resolved) : null;
    // Its triggers' and actions' own row writes wait for the holder's row locks there, as its own
    // do (`rowLocks`, and `keyShares` for a key change), and a parent-side check's FOR KEY SHARE of
    // child rows waits for the holder's FOR UPDATE there (`keyLocks`): each then queues behind the
    // writers waiting ahead of it on those rows (#69 r13 review P2: run at once, a waiting INSERT's
    // trigger UPDATE, or a parent DELETE's NO ACTION check, SET NULL or CASCADE, reached a row A
    // held ahead of a write queued on it; main's arrival order was PostgreSQL's).
    const shares = new Set<Key>(),
      firedRows = new Set<Key>(),
      firedKeys = new Set<Key>(),
      checks = new Set<Key>();
    const locks =
      table === null || step.kind !== "relation" || step.fires === undefined
        ? resolved
        : [
            ...resolved,
            ...firedLocks(
              table,
              step.fires,
              [committed],
              firedRows,
              shares,
              step.sets,
              firedKeys,
              checks,
            ),
          ];
    if (
      [...shares, ...checks].some((key) => holder?.keyLocks.has(key) === true) ||
      [...firedRows].some((key) => holder?.rowLocks.has(key) === true) ||
      [...firedKeys].some((key) => holder?.keyShares.has(key) === true)
    ) {
      ranAtOnce = false;
      rowWait = true;
    }
    for (const key of [...shares, ...checks]) mine.shares.add(key);
    for (const key of firedRows) mine.rows.add(key);
    for (const key of firedKeys) mine.keys.add(key);
    for (const [i, { key, mode }] of locks.entries()) {
      mine.tables.set(key, mine.tables.get(key) === true || mode === "RowExclusive");
      if (
        holder?.modes.get(key)?.some((held) => conflicts(mode, held)) === true ||
        queued.conflicts(key, mode)
      ) {
        ranAtOnce = false;
        locked = true;
        if (i < resolved.length) return wait();
        // A fired action takes this lock while executing. Finish resolving the statement's own
        // relations: unless that resolution also waits, an analysis error is its answer now.
        rowWait = true;
        continue;
      }
      if (queued.ranAltered(key)) pending = true;
      if (queued.heldAltered(key)) held = true;
    }
    // The INSERT's target columns, checked on the catalog it arrived to once the target's lock
    // is granted: a source's lock it then waits for never delays this error (#69 r19 review P1-1:
    // it waited behind a lock of its SELECT's table, and A then added the column it named).
    if (!pending && !held && step.kind === "relation" && step.insertColumns !== undefined) {
      const target = committed.tableByName(step.name);
      if (target !== undefined)
        try {
          insertTargets(target, step.insertColumns);
        } catch (error) {
          if (error instanceof PlanningError) return { kind: "final" };
          throw error;
        }
    }
    // A trigger only an uncommitted writer created: its table's lock is granted at once (nothing
    // above blocked it), and the lookup then finds no committed trigger (#69 r7 review P1 4:
    // decided again once the waiter ahead was cancelled, it was kept waiting and dropped the
    // holder's trigger on its turn).
    if (step.kind === "trigger" && !committed.triggers.some((t) => t.name === step.name)) {
      if (!pending) return { kind: "final" };
      return wait();
    }
  }
  // A writer waiting ahead of it (not one PostgreSQL ran at once, which already holds what it
  // locks) reaches the same rows first once it runs: it waits behind it, in arrival order, as
  // PostgreSQL's tuple lock and unique index queue it behind a writer that changed the row, or
  // inserted or deleted the key, first. next/ knows tables, not rows, so it compares by table, on
  // every table, the holder's too (#69 r15 review P1 2: on a table the holder held rows of, a later
  // child INSERT or key INSERT passed a waiting DELETE of another row, which no PostgreSQL history
  // does, and main matched PostgreSQL there). Where the writer ahead waits for the holder's very
  // row, PostgreSQL's later writer passes it when it needs another row; next/ keeps arrival order
  // there, main's answer (`ROW_LOCKS_BY_TABLE` in testing/divergences.ts).
  // It waits only for writers that arrived before it, as `queued` holds (and only those ahead of
  // it when it is decided again), so these waits are acyclic; each is a place in the one writer
  // queue, served in arrival order, so none outlasts the writers ahead of it.
  const behind =
    [...mine.shares].some((key) => queued.keyLocks(key)) ||
    [...mine.rows].some((key) => queued.rowLocks(key)) ||
    [...mine.keys].some((key) => queued.keyShares(key)) ||
    [...mine.inserts].some((key) => queued.keyLocks(key)) ||
    // A writer waiting for a row of A's scans with the snapshot it took on arrival, and a write
    // PostgreSQL runs beside it reads without it: where one writes a table the other reads or
    // writes, neither sees the other's rows, which next/'s order keeps only by arrival (review r16).
    [...mine.tables].some(([key, writes]) => queued.locks(key, writes));
  if (behind) {
    if (ranAtOnce) held = true;
    rowWait = true;
  }
  if (pending) return wait();
  // Not analysed on arrival behind a writer PostgreSQL ran at once that created or dropped a type
  // or a sequence: PostgreSQL analysed this one on the catalog that writer left, which next/'s
  // arrival plan has not got, so it is planned on its turn (#69 r12 review P2: a cast to a type
  // created so was 42704 at once; PostgreSQL waited for the row and served it).
  if (rowWait)
    return queued.ranChanged(UNNAMED_CHANGE, false)
      ? wait()
      : {
          kind: "wait",
          created,
          racing,
          ranAtOnce,
          analysed: true,
          ...(held ? { held: true as const } : {}),
        };
  return { kind: "run", created, racing, ranAtOnce };
}
