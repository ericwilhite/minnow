/**
 * Row triggers around the writers that go one row at a time (the owner runs the bodies). A
 * statement with hooks computes, fires, writes and returns one row before it looks at the next, as
 * PostgreSQL does.
 */
import type { MaybePromise } from "../access/key-index.js";
import type { Statement } from "../access/modify.js";
import type { Grant } from "../memory/governor.js";
import type { Vector } from "../vector/vector.js";

export type RowHookEvent = "insert" | "update" | "delete";

/** The owner pays for one row's OLD and NEW views (sort-row.ts) and for what it notes. */
export interface RowTriggerHooks {
  /** Called once per row of the statement's input, before anything is done for it. */
  row(): void;
  /** Runs the BEFORE triggers. The generated columns of `newRow` need no value yet. */
  before(
    event: RowHookEvent,
    oldRow: readonly Vector[] | null,
    newRow: readonly Vector[] | null,
  ): Promise<void>;
  /** Notes the AFTER triggers of a row that was written. */
  after(
    event: RowHookEvent,
    oldRow: readonly Vector[] | null,
    newRow: readonly Vector[] | null,
  ): MaybePromise<void>;
  /** Runs the AFTER triggers noted, once every row is written. */
  flushAfter(): Promise<void>;
  /** What keeps that memory: the statement's own while it waits, like its query's grants. */
  readonly grants: readonly Grant[];
  /** What the query of the body that runs now keeps, its rows still being written included. */
  bodyGrants(): Iterable<Grant>;
  /** The execution whose rows fire them says what it keeps while a body runs (`outerGrants`). */
  within(keeps: () => readonly Grant[]): void;
  /** Idempotent. The writer closes it, or whoever ends a statement that never made one. */
  close(): void;
}

const hooksOf = new WeakMap<Statement, RowTriggerHooks>();

export function registerRowHooks(statement: Statement, hooks: RowTriggerHooks): void {
  hooksOf.set(statement, hooks);
}

export function rowHooksFor(statement: Statement): RowTriggerHooks | undefined {
  return hooksOf.get(statement);
}
