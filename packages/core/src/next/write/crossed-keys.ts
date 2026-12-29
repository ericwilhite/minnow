/**
 * Whether the foreign-key actions of an UPDATE can write one column of a child row over two paths.
 *
 * `t` gives `a` its key, and `c` references both: a changed key of `t` reaches the same column of `c`
 * directly and through `a`. PostgreSQL runs the actions row by row, and each finds the children as the
 * ones before it left them. Here the children of many rows change together, or the actions of one path
 * run ahead of those of the other. That gives the same rows where every action on both paths hands on
 * the same key, and no row takes the key that another one had. Elsewhere the result would depend on the
 * order, so the statement is refused before an action writes.
 *
 * Two foreign keys to one parent table are one path where the same actions write the keys they
 * reference: those of one child table do run in PostgreSQL's order (owner/registry-following.ts).
 */
import {
  updateAction,
  type CatalogView,
  type ForeignKeyDef,
  type TableDef,
} from "../access/catalog.js";
import { UnsupportedPlanError } from "../errors.js";
import { need } from "./bytes.js";
import { followersOf } from "./referential-order.js";

/** Two foreign keys of one table that write a column of it over different paths. */
export interface CrossedKeys {
  readonly child: string;
  readonly column: string;
  readonly keys: readonly [string, string];
  /**
   * The unique key of the changed table that names the one row both paths come from. Null where they
   * may come from two rows, or an action writes something else than the key.
   */
  readonly row: number | null;
}

/** What the actions write to a column. */
interface Written {
  /** The columns of the changed table whose value it gets; null for any other value. */
  readonly from: Set<number | null>;
  /** Whether that may be another value than it has. */
  isNew: boolean;
}

const crossings = new WeakMap<CatalogView, Map<string, readonly CrossedKeys[]>>();

/** Those that an UPDATE of these columns of `table` meets. It follows from the definitions alone. */
export function crossedKeys(
  catalog: CatalogView,
  table: TableDef,
  changed: ReadonlySet<number>,
): readonly CrossedKeys[] {
  let known = crossings.get(catalog);
  if (known === undefined)
    crossings.set(catalog, (known = new Map<string, readonly CrossedKeys[]>()));
  const name = `${String(table.id)}:${[...changed].sort((a, b) => a - b).join()}`;
  let found = known.get(name);
  if (found === undefined) known.set(name, (found = find(catalog, table, changed)));
  return found;
}

const sharing = new WeakMap<CatalogView, boolean>();

/** Whether two foreign keys of a table share a column: without, no paths meet. */
export function doKeysShare(catalog: CatalogView): boolean {
  let known = sharing.get(catalog);
  if (known === undefined) {
    known = catalog.tables.some(({ foreignKeys }) => {
      const columns = foreignKeys.flatMap(({ columnIds }) => columnIds);
      return new Set(columns).size < columns.length;
    });
    sharing.set(catalog, known);
  }
  return known;
}

/** `isTaken`: a row takes a key that another one had. */
export const crossedKeysRefusal = (
  table: TableDef,
  { child, column, keys }: CrossedKeys,
  isTaken: boolean,
): UnsupportedPlanError =>
  new UnsupportedPlanError(
    `a statement that ${isTaken ? `gives a row of table "${table.name}" the key of another one` : `changes the keys of several rows of table "${table.name}"`} while foreign keys "${keys[0]}" and "${keys[1]}" both write column "${column}" of table "${child}": change the rows one at a time`,
  );

const moves = (fk: ForeignKeyDef): boolean => {
  const action = updateAction(fk);
  return action === "follow" || action === "cascade";
};
const asks = (fk: ForeignKeyDef): boolean => {
  const action = updateAction(fk);
  return action === "restrict" || action === "noAction";
};

function find(
  catalog: CatalogView,
  root: TableDef,
  changed: ReadonlySet<number>,
): readonly CrossedKeys[] {
  const written = new Map([
    [
      root.id,
      new Map(
        root.columns.map(({ id }): [number, Written] => [
          id,
          { from: new Set([id]), isNew: changed.has(id) },
        ]),
      ),
    ],
  ]);
  const byId = new Map(catalog.tables.map((table) => [table.id, table]));
  /** The columns of the parent that `fk` takes its own from. */
  const sources = (fk: ForeignKeyDef): readonly number[] =>
    byId.get(fk.parentTableId)?.indexes.find(({ id }) => id === fk.parentIndexId)?.columnIds ?? [];
  /** What `fk` writes to each of its columns; null if it does not act. */
  const writes = (fk: ForeignKeyDef): readonly Written[] | null => {
    const above = written.get(fk.parentTableId);
    const key = sources(fk).map(
      (id) => above?.get(id) ?? { from: new Set<number | null>([null]), isNew: false },
    );
    if (asks(fk) || !key.some(({ isNew }) => isNew)) return null;
    return moves(fk) ? key : key.map(() => ({ from: new Set([null]), isNew: true }));
  };

  // Foreign keys may form a circle: a table is met again as long as there is something new.
  const queue = [root.id];
  for (let id = queue.pop(); id !== undefined; id = queue.pop())
    for (const { child, fk } of followersOf(catalog, id)) {
      const values = writes(fk);
      if (values === null) continue;
      let columns = written.get(child.id);
      if (columns === undefined) written.set(child.id, (columns = new Map<number, Written>()));
      /** Whether that is something new. */
      const add = (columnId: number, { from, isNew }: Written): boolean => {
        const known = columns.get(columnId);
        if (known === undefined) columns.set(columnId, { from: new Set(from), isNew });
        else {
          if ([...from].every((one) => known.from.has(one)) && (known.isNew || !isNew))
            return false;
          for (const one of from) known.from.add(one);
          known.isNew ||= isNew;
        }
        return true;
      };
      const added = [
        ...values.map((value, n) => add(need(fk.columnIds[n]), value)),
        // A generated column may change with any other.
        ...child.columns
          .filter(({ generatedSql }) => generatedSql !== null)
          .map(({ id: columnId }) => add(columnId, { from: new Set([null]), isNew: true })),
      ];
      if (added.includes(true)) queue.push(child.id);
    }

  /** The foreign keys, or the statement itself (null), that change the key `fk` references. */
  const writers = (fk: ForeignKeyDef): ReadonlySet<number | null> => {
    const key = sources(fk);
    const above = byId.get(fk.parentTableId)?.foreignKeys ?? [];
    return new Set([
      ...(fk.parentTableId === root.id ? [null] : []),
      ...above.flatMap((one) =>
        writes(one)?.some(({ isNew }, n) => isNew && key.includes(one.columnIds[n] ?? -1)) === true
          ? [one.id]
          : [],
      ),
    ]);
  };
  const found: CrossedKeys[] = [];
  for (const id of written.keys()) {
    const child = byId.get(id);
    if (child === undefined) continue;
    const acting = child.foreignKeys.flatMap((fk) => {
      const values = writes(fk);
      return values === null ? [] : [{ fk, values, writers: writers(fk) }];
    });
    for (const [n, a] of acting.entries())
      for (const b of acting.slice(n + 1)) {
        if (
          a.fk.parentTableId === b.fk.parentTableId &&
          a.writers.size === b.writers.size &&
          [...a.writers].every((writer) => b.writers.has(writer))
        )
          continue;
        const shared = a.fk.columnIds.flatMap((columnId, k) => {
          const [one, other] = [a.values[k], b.values[b.fk.columnIds.indexOf(columnId)]];
          return one && other ? [{ columnId, one, other, isNew: one.isNew || other.isNew }] : [];
        });
        const met = shared.find(({ isNew }) => isNew);
        if (met === undefined) continue;
        found.push({
          child: child.name,
          column: child.columns.find((column) => column.id === met.columnId)?.name ?? "",
          keys: [a.fk.name, b.fk.name],
          row: rowOf(shared),
        });
      }
  }
  return found;

  function rowOf(
    shared: ReadonlyArray<{ one: Written; other: Written; isNew: boolean }>,
  ): number | null {
    const from = new Set<number>();
    for (const { one, other, isNew } of shared) {
      const [column = null] = one.from;
      if (column !== null && one.from.size === 1 && other.from.size === 1 && other.from.has(column))
        from.add(column);
      // (Else both write what it had.)
      else if (isNew) return null;
    }
    const keys = followersOf(catalog, root.id).map(({ fk }) => fk.parentIndexId);
    const key = root.indexes.find(
      ({ id, unique, columnIds }) =>
        unique && keys.includes(id) && columnIds.every((columnId) => from.has(columnId)),
    );
    return key?.id ?? null;
  }
}
