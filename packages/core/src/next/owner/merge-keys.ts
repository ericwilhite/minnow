/**
 * `mergeKey`: the row `from` goes, everything that referenced it references the row `to`, and its
 * key forwards there.
 *
 * One transaction of several statements. The first (`takeSource`) takes the source row away and
 * records its forward, so what a trigger of a later one still writes with the old key goes to the
 * target. Then each reference moves by an UPDATE of the table that holds it (`referenceUpdates`):
 * rows that reference the source are found, checked and rekeyed, and fire their triggers, as with
 * any UPDATE. A failure of one undoes the transaction.
 */
import { quoteSqlIdentifier } from "../../engine/sql-quote.js";
import type { TableDef } from "../access/catalog.js";
import type { PhysicalType } from "../types.js";
import type { Vector } from "../vector/vector.js";
import { need } from "../write/bytes.js";
import { keyColumns, keyTypes, oneRow, primaryIndex, rowKey } from "../write/key-forwards.js";
import { followersOf } from "../write/referential-order.js";
import type { StatementImpl } from "../write/transaction.js";
import { MissingKeyError } from "./errors.js";
import { inputSource, valueReader, type FollowBatchOptions } from "./follow-keys.js";
import type { WireValue } from "./protocol.js";

/** The two rows, in the columns that the table's key and the references to it name. */
export interface MergedRows {
  readonly source: readonly Vector[];
  readonly target: readonly Vector[];
}

export interface MergeUpdate {
  readonly sql: string;
  readonly types: readonly PhysicalType[];
  readonly params: readonly WireValue[];
  /** Of the target row itself, which fires no triggers. */
  readonly ofTarget: boolean;
}

/** The two keys of a merge: as they were given, and the current ones (`null`: the same). */
export interface MergeKeys {
  readonly given: readonly [readonly Vector[], readonly Vector[]];
  readonly current: readonly [readonly Vector[] | null, readonly Vector[] | null];
}

/** `keys`: the source's key and then the target's. `forwards` is null when none can be stored. */
export async function mergeKeys(
  options: Omit<FollowBatchOptions, "forwards"> & {
    readonly forwards: FollowBatchOptions["forwards"] | null;
  },
): Promise<MergeKeys> {
  const { table, keys, forwards, now } = options;
  const given: Array<readonly Vector[]> = [];
  const current: Array<readonly Vector[] | null> = [];
  const source = inputSource(keyTypes(table), keys, options);
  try {
    for (let item = await source.next(); item !== null; item = await source.next()) {
      const { columns, length } = item.batch;
      const followed = await forwards?.resolve(table, columns, null, length, now);
      for (let row = 0; row < length; row++) {
        given.push(columns.map((vector) => oneRow(vector, row)));
        current.push(followed?.get(row) ?? null);
      }
    }
  } finally {
    source.release();
  }
  return {
    given: [need(given[0]), need(given[1])],
    current: [current[0] ?? null, current[1] ?? null],
  };
}

function missing(table: TableDef, key: readonly Vector[], argument: "from" | "to"): Error {
  const values = key.map((vector) => valueReader(vector.type)(vector, 0));
  const [only] = values;
  return new MissingKeyError(
    table.name,
    (values.length === 1 ? only : values) as MissingKeyError["key"],
    argument,
  );
}

/** Takes the source row away; null when both keys name one row, which stays. */
export async function takeSource(
  statement: StatementImpl,
  table: TableDef,
  { given: [from, to], current }: MergeKeys,
): Promise<MergedRows | null> {
  const sourceKey = rowKey(current[0] ?? from, 0);
  const targetKey = rowKey(current[1] ?? to, 0);
  const sourceRow = await statement.rowOfKey(table, sourceKey);
  if (isSameKey(sourceKey, targetKey)) {
    // A source that was followed here is merged: what is missing is its target.
    if (sourceRow === null)
      throw current[0] === null ? missing(table, from, "from") : missing(table, to, "to");
    return null;
  }
  if (sourceRow === null) throw missing(table, from, "from");
  const targetRow = await statement.rowOfKey(table, targetKey);
  if (targetRow === null) throw missing(table, to, "to");
  const named = new Set([
    ...need(primaryIndex(table)).columnIds,
    ...followersOf(statement.catalog, table.id).flatMap(({ child, fk }) => [
      ...need(table.indexes.find(({ id }) => id === fk.parentIndexId)).columnIds,
      ...(child.id === table.id ? fk.columnIds : []),
    ]),
  ]);
  const view = statement.current().internalTable(table.id);
  const source = await statement.readRowColumns(view, [sourceRow], named);
  const target = await statement.readRowColumns(view, [targetRow], named);
  await statement.takeMerged(table, sourceRow, source, target);
  return { source, target };
}

/** Refuses a merge whose own cascades took the target's key away. */
export async function checkTarget(
  statement: StatementImpl,
  table: TableDef,
  { target }: MergedRows,
): Promise<void> {
  const key = need(primaryIndex(table)).columnIds.map((id) =>
    need(target[table.columns.findIndex((column) => column.id === id)]),
  );
  if ((await statement.rowOfKey(table, rowKey(key, 0))) === null) throw changesTarget();
}

const changesTarget = (): Error =>
  new TypeError("Merge references would change the source or target primary key");

/** What moves every reference from the source to the target, a row in one UPDATE. */
export function referenceUpdates(
  catalog: StatementImpl["catalog"],
  table: TableDef,
  { source, target }: MergedRows,
): MergeUpdate[] {
  const at = (columnId: number) => table.columns.findIndex(({ id }) => id === columnId);
  const primary = need(primaryIndex(table)).columnIds.map(at);
  const byTable = new Map<TableDef, Reference[]>();
  for (const { child, fk } of followersOf(catalog, table.id)) {
    const parentColumns = need(table.indexes.find(({ id }) => id === fk.parentIndexId)).columnIds;
    if (child.id === table.id && movesTarget(table, fk, parentColumns, { source, target }))
      throw changesTarget();
    const columns = parentColumns.map(at);
    const [from, to] = [source, target].map((row) =>
      columns.map((c) => valueReader(need(row[c]).type)(need(row[c]), 0)),
    );
    // Nothing references a key that holds a NULL.
    if (need(from).includes(null)) continue;
    const reference: Reference = {
      columns: fk.columnIds.map((id) => need(child.columns.find((column) => column.id === id))),
      from: need(from),
      to: need(to),
    };
    const others = byTable.get(child);
    if (others === undefined) byTable.set(child, [reference]);
    else others.push(reference);
  }
  const updates: MergeUpdate[] = [];
  for (const [child, references] of byTable) {
    const each = [...references.keys()];
    if (child.id !== table.id) {
      updates.push(...each.map((n) => update(child, references, n, null)));
      continue;
    }
    const key = primary.map((c) => ({
      column: need(table.columns[c]),
      value: valueReader(need(target[c]).type)(need(target[c]), 0),
    }));
    for (const ofTarget of [true, false])
      updates.push(...each.map((n) => update(child, references, n, { key, ofTarget })));
  }
  return updates;
}

/** Whether the target row names the source by a column of its own key that would change. */
function movesTarget(
  table: TableDef,
  fk: TableDef["foreignKeys"][number],
  parentColumns: readonly number[],
  { source, target }: MergedRows,
): boolean {
  const named = keyColumns(table, fk.columnIds, target);
  const primary = need(primaryIndex(table)).columnIds;
  const next = keyColumns(table, parentColumns, target);
  return (
    isSameKey(rowKey(named, 0), rowKey(keyColumns(table, parentColumns, source), 0)) &&
    fk.columnIds.some(
      (id, k) =>
        primary.includes(id) && !isSameKey(rowKey([need(named[k])], 0), rowKey([need(next[k])], 0)),
    )
  );
}

const isSameKey = (left: Uint8Array, right: Uint8Array): boolean =>
  left.length === right.length && left.every((byte, k) => byte === right[k]);

interface Reference {
  readonly columns: ReadonlyArray<TableDef["columns"][number]>;
  readonly from: readonly WireValue[];
  readonly to: readonly WireValue[];
}

/**
 * The rows whose reference `n` names the source. All their references move at once, so no row is
 * updated twice, and those before `n` have moved already.
 */
function update(
  table: TableDef,
  references: readonly Reference[],
  n: number,
  target: {
    readonly key: ReadonlyArray<{
      readonly column: Reference["columns"][number];
      readonly value: WireValue;
    }>;
    readonly ofTarget: boolean;
  } | null,
): MergeUpdate {
  const types: PhysicalType[] = [];
  const params: WireValue[] = [];
  const slot = (type: PhysicalType, value: WireValue): string => {
    types.push(type);
    return `$${String(params.push(value))}`;
  };
  const named = ({ columns, from }: Reference): string =>
    columns
      .map(
        (column, k) => `${quoteSqlIdentifier(column.name)} = ${slot(column.type, from[k] ?? null)}`,
      )
      .join(" AND ");
  const [first, ...others] = references.slice(n);
  const { columns, to } = need(first);
  const set = columns.map(
    (column, c) => `${quoteSqlIdentifier(column.name)} = ${slot(column.type, to[c] ?? null)}`,
  );
  // The first reference that names the source decides a column that several share.
  for (const column of new Set(others.flatMap((other) => other.columns))) {
    if (columns.includes(column)) continue;
    const cases = others.flatMap((other) => {
      const c = other.columns.indexOf(column);
      if (c < 0) return [];
      return [`WHEN ${named(other)} THEN ${slot(column.type, other.to[c] ?? null)}`];
    });
    const name = quoteSqlIdentifier(column.name);
    set.push(`${name} = CASE ${cases.join(" ")} ELSE ${name} END`);
  }
  let where = named(need(first));
  if (target !== null) {
    const key = target.key
      .map(
        ({ column, value }) => `${quoteSqlIdentifier(column.name)} = ${slot(column.type, value)}`,
      )
      .join(" AND ");
    where += target.ofTarget ? ` AND ${key}` : ` AND NOT (${key})`;
  }
  return {
    sql: `UPDATE ${quoteSqlIdentifier(table.name)} SET ${set.join(", ")} WHERE ${where}`,
    types,
    params,
    ofTarget: target?.ofTarget === true,
  };
}
