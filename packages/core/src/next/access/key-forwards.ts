/**
 * The table of stored key forwards: one row for every retired primary key that still leads to the
 * row which held it (docs: sql/changing-keys).
 *
 * ## A built-in table
 * Its definition and ids are part of the format, not of a database's catalog: `CatalogView.table`
 * answers for its id, `CatalogView.tables` and `tableByName` never name it. So no listing, SQL name
 * or change record can show it. Its storage exists from the first recorded forward on; until then a
 * database holds nothing for it. Everything else (commits, rollback, snapshots, flushes, recovery,
 * exports) treats it as any table.
 *
 * ## Rows
 * - `fromRef` (unique): the retired key. `fromValues`: the same key, lossless.
 * - `toRef`, `toValues`: the key its row has now, or had when it was deleted. A rekey moves it.
 *   Where a row was given the retired key back, neither names a key any more, and the row only keeps
 *   the change for access/key-changes.ts.
 * - `noticedTo`: the key the recording statement gave the row, once `toValues` has moved on.
 * - `expiresAt`: followed while the clock is below it (milliseconds since the epoch).
 * - `ordinal`: access/key-changes.ts.
 * One more row, whose `fromRef` names no table, keeps the ordinals given and lost (`toValues`).
 */
import { KEY_FORWARDS_SCHEMA_VERSION, KEY_FORWARDS_TABLE_ID } from "../format/built-in-tables.js";
import type { ColumnDef, IndexDef, TableDef } from "./catalog.js";
import type { PhysicalType } from "../types.js";
import type { Vector } from "../vector/vector.js";

export { KEY_FORWARDS_TABLE_ID };

const column = (
  offset: number,
  name: string,
  kind: "bytes" | "int64",
  nullable = false,
): ColumnDef => ({
  id: KEY_FORWARDS_TABLE_ID + offset,
  name,
  type: { kind } satisfies PhysicalType,
  declared:
    kind === "bytes"
      ? { type: "string", declaredTypeName: "BYTEA" }
      : { type: "number", integer: true, declaredTypeName: "BIGINT" },
  nullable,
  defaultSql: null,
  generatedSql: null,
  identitySequence: null,
  missing: null,
});

const index = (offset: number, name: string, columnId: number, unique: boolean): IndexDef => ({
  id: KEY_FORWARDS_TABLE_ID + offset,
  name,
  tableId: KEY_FORWARDS_TABLE_ID,
  columnIds: [columnId],
  unique,
  kind: "ordered",
  role: "secondary",
});

const ordinal = column(0, "ordinal", "int64");
const fromRef = column(1, "from_ref", "bytes");
const fromValues = column(2, "from_values", "bytes");
const toRef = column(3, "to_ref", "bytes");
const toValues = column(4, "to_values", "bytes");
const noticedTo = column(5, "noticed_to", "bytes", true);
const expiresAt = column(6, "expires_at", "int64");

/** Positions of the columns in `KEY_FORWARDS_TABLE.columns`. */
export const ForwardColumn = {
  ordinal: 0,
  fromRef: 1,
  fromValues: 2,
  toRef: 3,
  toValues: 4,
  noticedTo: 5,
  expiresAt: 6,
} as const;

export const ForwardIndex = {
  from: KEY_FORWARDS_TABLE_ID,
  to: KEY_FORWARDS_TABLE_ID + 1,
  ordinal: KEY_FORWARDS_TABLE_ID + 2,
} as const;

export const KEY_FORWARDS_TABLE: TableDef = Object.freeze({
  id: KEY_FORWARDS_TABLE_ID,
  name: "\u0000minnow-key-forwards",
  schemaVersion: KEY_FORWARDS_SCHEMA_VERSION,
  columns: [ordinal, fromRef, fromValues, toRef, toValues, noticedTo, expiresAt],
  primaryKey: null,
  indexes: [
    index(0, "\u0000minnow-key-forwards-from", fromRef.id, true),
    index(1, "\u0000minnow-key-forwards-to", toRef.id, false),
    index(2, "\u0000minnow-key-forwards-ordinal", ordinal.id, true),
  ],
  foreignKeys: [],
  checks: [],
});

/** Stands for the forwards of one table's keys among the tables a live query depends on. */
export const forwardsOf = (tableId: number): number => -tableId;

/** What forwarding a statement does: `now` is its one reading of the owner's clock. */
export interface ForwardingClock {
  readonly now: number;
  /** 0: no key is followed and no forward is added. */
  readonly retentionMs: number;
}

/** Stored forwards at one snapshot. */
export interface KeyForwards {
  /**
   * The current key of every row (0 to `count` - 1, or those `rows` names) of `columns` that names a
   * row of the table by an old key: one-row vectors, by row. `columns` are the table's primary key's
   * types and order, and a row with a NULL has none. A key that holds a foreign key of a rekeyed row
   * is an old key too.
   */
  resolve(
    table: Pick<TableDef, "id">,
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
    now: number,
  ): Promise<ReadonlyMap<number, readonly Vector[]>>;
  /** Whether `tableId` currently keeps any stored forward row (active, expired, or spent). */
  hasTable(tableId: number): Promise<boolean>;
}
