/**
 * Key forwards of a native root's rows (write/key-moves.ts): each row's references and primary key
 * go through the same rules as an ordinary writer's batch, one row at a time. The images of a row
 * are borrowed from the registry only while its few key columns are copied, so no lease is held
 * while forwards are read or written.
 */
import type { TableDef } from "../access/catalog.js";
import { KEY_FORWARDS_TABLE, KEY_FORWARDS_TABLE_ID } from "../access/key-forwards.js";
import type { CommandToken, RowImageRef, WriteEvent } from "../access/statement-command.js";
import { layoutOf } from "../types.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import { need } from "../write/bytes.js";
import {
  forwardColumns,
  primaryIndex,
  sameValue,
  withRows,
  type KeyRow,
  type NewForward,
} from "../write/key-forwards.js";
import type { ChangedKeys, ForwardWriter } from "../write/key-moves.js";
import { inputBytes } from "../write/step-charge.js";
import type { NativePrimaryAdapter } from "../write/primary-command.js";
import type { StatementImpl } from "../write/transaction.js";
import type { RegistryImages } from "./registry-images.js";

/** Who writes a row: its statement, another row's change (a parent's, or `mergeKey`), a body. */
export type RowOrigin = "statement" | "row" | "body";

export interface NativeKeyMovesScope {
  readonly statement: StatementImpl;
  readonly primary: NativePrimaryAdapter;
  readonly images: RegistryImages;
  releaseIdleStep(): void;
}

interface KeyRows {
  readonly old: KeyRow | null;
  readonly next: KeyRow;
}

const NO_ROWS: ReadonlyMap<number, Vector> = new Map();
const ONE_ROW = { rows: null, from: 0, count: 1 } as const;

export class NativeKeyMoves {
  #command: CommandToken | null = null;

  constructor(readonly scope: NativeKeyMovesScope) {
    scope.statement.nativeForwards = this.#writer();
  }

  /** Whether a stored forward can concern this table's rows. */
  #concerned(table: TableDef): boolean {
    const { statement } = this.scope;
    return (
      (table.primaryKey !== null || table.foreignKeys.length > 0) &&
      (statement.forwardsStored || statement.moves?.wrote === true)
    );
  }

  async #keys(images: RowImageRef, table: TableDef, signal: AbortSignal): Promise<KeyRows> {
    const named = new Set([
      ...(primaryIndex(table)?.columnIds ?? []),
      ...table.foreignKeys.flatMap(({ columnIds }) => columnIds),
    ]);
    const copy = (row: Batch): KeyRow =>
      table.columns.map(({ id }, c) =>
        named.has(id) ? withRows(need(row.columns[c]), 1, NO_ROWS) : undefined,
      );
    const lease = await this.scope.images.readRowImages(images, signal);
    try {
      return { old: lease.old === null ? null : copy(lease.old), next: copy(need(lease.new)) };
    } finally {
      lease.release();
    }
  }

  /** NEW with the current keys in place of the old ones its foreign keys name. */
  async follow(
    command: CommandToken,
    table: TableDef,
    images: RowImageRef,
    origin: RowOrigin,
    signal: AbortSignal,
  ): Promise<RowImageRef> {
    if (table.foreignKeys.length === 0 || !this.#concerned(table)) return images;
    const moves = need(this.scope.statement.moves);
    const { old, next } = await this.#keys(images, table, signal);
    const assigned = old === null ? null : new Set(changedColumns(table, old, next));
    if (assigned?.size === 0) return images;
    const replaced = await this.#as(command, () =>
      moves.follow(
        table,
        next,
        1,
        null,
        assigned,
        old,
        origin === "row" ? "take" : "refuse",
        origin === "body",
      ),
    );
    if (replaced === null) return images;
    const patches = [...replaced].map(([c, value]) => ({
      columnId: need(table.columns[c]).id,
      value,
    }));
    return this.scope.images.derive(images, "new", patches, signal);
  }

  /** `KeyMoves.claim`, just before the row is written. */
  async claim(
    command: CommandToken,
    table: TableDef,
    images: RowImageRef,
    origin: RowOrigin,
    signal: AbortSignal,
  ): Promise<void> {
    if (table.primaryKey === null || !this.#concerned(table)) return;
    const { old, next } = await this.#keys(images, table, signal);
    const moves = need(this.scope.statement.moves);
    await this.#as(command, () => moves.claim(table, next, null, 1, old, origin === "row"));
  }

  /** What an update makes of a primary key; the images are borrowed only for this call. */
  changed(table: TableDef, old: Batch, next: Batch, oldRowId: number): ChangedKeys | null {
    return (
      this.scope.statement.moves?.changed(table, old.columns, next.columns, [oldRowId]) ?? null
    );
  }

  async moved(command: CommandToken, table: TableDef, keys: ChangedKeys): Promise<void> {
    await this.#as(command, () => need(this.scope.statement.moves).moved(table, keys));
  }

  /** After every body and check of the root. */
  async finish(command: CommandToken): Promise<void> {
    const { moves } = this.scope.statement;
    if (moves?.wrote === true) await this.#as(command, () => moves.finish());
  }

  /** Forward rows go under the command whose row they belong to. */
  async #as<T>(command: CommandToken, run: () => Promise<T>): Promise<T> {
    const outer = this.#command;
    this.#command = command;
    try {
      return await run();
    } finally {
      this.#command = outer;
    }
  }

  #writer(): ForwardWriter {
    return {
      insert: async (rows) => {
        for (const row of rows) await this.#write("insert", null, null, row);
      },
      update: async (rows) => {
        for (const { old, next } of rows) await this.#write("update", old.rowId, old, next);
      },
      delete: async (rows) => {
        for (const row of rows) await this.#write("delete", row.rowId, row, null);
      },
    };
  }

  async #write(
    event: WriteEvent,
    rowId: number | null,
    old: NewForward | null,
    next: NewForward | null,
  ): Promise<void> {
    const { primary } = this.scope;
    const columns = next === null ? null : forwardColumns([next]);
    const widths = KEY_FORWARDS_TABLE.columns.map(({ type }, c) =>
      columns === null || layoutOf(type) !== "varlen" ? 0 : inputBytes(need(columns[c]), ONE_ROW),
    );
    this.scope.releaseIdleStep();
    const token = await primary.prepare(
      need(this.#command),
      KEY_FORWARDS_TABLE_ID,
      event,
      rowId,
      widths,
    );
    const batch = (vectors: FlatVector[]): Batch => ({
      length: 1,
      columns: vectors,
      selection: null,
    });
    await primary.apply(
      token,
      old === null ? null : batch(forwardColumns([old])),
      columns === null ? null : batch(columns),
    );
  }
}

/** The columns whose NEW value is another than OLD. */
const changedColumns = (table: TableDef, old: KeyRow, next: KeyRow): number[] =>
  table.columns.flatMap(({ id }, c) => {
    const [before, after] = [old[c], next[c]];
    return before === undefined || after === undefined || sameValue(before, after) ? [] : [id];
  });
