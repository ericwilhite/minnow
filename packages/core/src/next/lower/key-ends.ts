/**
 * The newest rows of each key.
 *
 *     SELECT c.id, x.body FROM chat c
 *     LEFT JOIN LATERAL (SELECT body FROM message m WHERE m.chat = c.id
 *                        ORDER BY m.at DESC LIMIT 1) x ON true
 *     ORDER BY c.updated DESC LIMIT 20
 *
 * Decorrelation ranks every message of its chat and keeps rank 1; `max(m.at)` per chat reduces
 * them all to one. When the messages are looked up by chat, and an index holds them by
 * `(chat, at)`, the wanted rows lie at one end of each chat's entries. The lookup is told so
 * (`KeyEnds`, ir.ts), and reads a few rows however long the chat is.
 *
 * ## When it holds
 * A partition is made of whole keys: the columns it groups by are index columns the lookup holds
 * equal. Then the first `n` rows of a partition are among the first `n` of its keys. The first sort
 * keys must follow in the index, in one direction. Rows that tie on them with the last wanted one
 * are read too: the rank then chooses among them as it does among all rows, and `LIMIT 1 OFFSET 1`
 * never repeats the row of `LIMIT 1`. Nothing between the lookup and the rank may drop some rows of
 * a key: filters and joins on the way read only the columns held equal, so they keep or drop all.
 */
import type { IndexDef, TableDef } from "../access/catalog.js";
import type { KeyEnds, Rel } from "../ir/ir.js";
import { samePhysicalType } from "../types.js";
import { byteCollation } from "./access-path.js";
import { isPureNonVolatileExpr } from "./aggregate-pushdown.js";
import { extremeColumn, rankLimit } from "./nearest-rows.js";
import { columnsIn, type PlanBuilder } from "./plan.js";
import { mapInputs } from "./tree.js";

type Join = Extract<Rel, { op: "join" }>;
type Lookup = Extract<Rel, { op: "keyLookup" | "indexRange" }>;

/** What the operator above needs of its input, over that input's columns. */
interface Wanted {
  readonly rows: number;
  /** Columns with one value in all rows of a key. */
  readonly held: readonly number[];
  readonly order: ReadonlyArray<{ readonly index: number; readonly descending: boolean }>;
  /** Whether rows that tie with the last one are wanted too, for the operator to choose from. */
  readonly ties: boolean;
}

const NO_SLOTS: ReadonlySet<number> = new Set();

/** `wanted` with its columns moved by `to`, or null when one has no place there. */
function moved(wanted: Wanted, to: (index: number) => number | null): Wanted | null {
  const held: number[] = [];
  for (const index of wanted.held) {
    const at = to(index);
    if (at === null) return null;
    held.push(at);
  }
  const order: Array<Wanted["order"][number]> = [];
  for (const key of wanted.order) {
    const at = to(key.index);
    if (at === null) return null;
    order.push({ ...key, index: at });
  }
  return { ...wanted, held, order };
}

/** `wanted` of one side of an inner or semi join, whose columns start at `from`; or null. */
function ofSide(join: Join, side: "left" | "right", wanted: Wanted): Wanted | null {
  const width = join.left.output.length;
  const [own, other] =
    side === "left" ? [join.leftKeys, join.rightKeys] : [join.rightKeys, join.leftKeys];
  const from = side === "left" ? 0 : width;
  const input = join[side];
  const within = moved(wanted, (index) => {
    if (index >= from && index < from + input.output.length) return index - from;
    // A column of the other side: the one it is joined to has the same value.
    const apart = index - (side === "left" ? width : 0);
    const key = other.findIndex((expr) => expr.op === "column" && expr.index === apart);
    const [here, there] = [own[key], other[key]];
    return here?.op === "column" &&
      there !== undefined &&
      join.nullSafe[key] !== true &&
      samePhysicalType(here.type, there.type)
      ? here.index
      : null;
  });
  if (within === null) return null;
  return { ...within, held: [...within.held, ...own.flatMap((expr) => [...columnsIn(expr)])] };
}

/** `node` with its lookup told of `wanted`, or null when there is none it holds for. */
function within(node: Rel, wanted: Wanted, builder: PlanBuilder): Rel | null {
  switch (node.op) {
    case "project": {
      const below = moved(wanted, (index) => {
        const expr = node.exprs[index];
        return expr?.op === "column" ? expr.index : null;
      });
      const input = below && within(node.input, below, builder);
      return input && { ...node, input };
    }
    case "filter": {
      if (!isPureNonVolatileExpr(node.predicate, NO_SLOTS)) return null;
      const held = [...wanted.held, ...columnsIn(node.predicate)];
      const input = within(node.input, { ...wanted, held }, builder);
      return input && { ...node, input };
    }
    case "join": {
      if ((node.kind !== "inner" && node.kind !== "semi") || node.residual !== null) return null;
      for (const side of ["left", "right"] as const) {
        if (side === "right" && node.kind === "semi") break;
        const below = ofSide(node, side, wanted);
        const input = below && within(node[side], below, builder);
        if (input !== null) return { ...node, [side]: input };
      }
      return null;
    }
    case "keyLookup":
    case "indexRange":
      return ofLookup(node, wanted, builder);
    default:
      return null;
  }
}

/** How many leading columns of its index `lookup` holds equal. */
function heldEqual(lookup: Lookup): number {
  if (lookup.op === "indexRange")
    return (lookup.page === undefined || lookup.page.instead === true) && !lookup.descending
      ? (lookup.equal ?? 0)
      : 0;
  return (lookup.keys[0]?.length ?? 0) + (lookup.arrayKeys === undefined ? 0 : 1);
}

function ofLookup(lookup: Lookup, wanted: Wanted, builder: PlanBuilder): Rel | null {
  const table = builder.catalog.table(lookup.tableId);
  const current = table?.indexes.find(({ id }) => id === lookup.indexId);
  const equal = heldEqual(lookup);
  if (table === undefined || current === undefined || equal === 0) return null;
  const columnId = (index: number): number => lookup.columns[index] ?? -1;
  const fixed = current.columnIds.slice(0, equal);
  if (!wanted.held.every((index) => fixed.includes(columnId(index)))) return null;
  // One key's rows all have the same value in a column held equal.
  const order = wanted.order.filter(({ index }) => !fixed.includes(columnId(index)));
  const descending = order[0]?.descending ?? false;
  /** How many of the sort keys follow in `index`; -1 when it cannot serve the lookup. */
  const follows = (index: IndexDef): number => {
    if (
      index.kind !== "ordered" ||
      index.invalid === true ||
      !fixed.every((id, at) => index.columnIds[at] === id) ||
      (index !== current && !complete(index, table))
    )
      return -1;
    const end = order.findIndex(
      (key, at) =>
        key.descending !== descending || index.columnIds[equal + at] !== columnId(key.index),
    );
    return end === -1 ? order.length : end;
  };
  let index = current;
  let sorted = follows(current);
  // The bounds of a range name columns of its own index.
  if (lookup.op === "keyLookup")
    for (const other of table.indexes) {
      const more = follows(other);
      if (more > sorted) [index, sorted] = [other, more];
    }
  if (sorted < Math.min(order.length, 1)) return null;
  const width = equal + sorted;
  const whole = width === index.columnIds.length;
  // Without a sort key the first rows in storage order are wanted. Entries with one key have it.
  if (order.length === 0 && !whole) return null;
  // Rows that tie on the sort keys the index has are for the others to order.
  const tied =
    sorted < order.length || (wanted.ties && !(whole && (index.unique || !descending))) ? width : 0;
  const ends: KeyEnds = { rows: wanted.rows, descending, tied };
  return { ...lookup, indexId: index.id, ends };
}

/** Whether `index` has an entry for every row: it leaves out those with a NULL. */
function complete(index: IndexDef, table: TableDef): boolean {
  return index.columnIds.every(
    (id) => table.columns.find((column) => column.id === id)?.nullable === false,
  );
}

/** The columns `orderBy` sorts by, or null when an index cannot have their order. */
function sortColumns(orderBy: Extract<Rel, { op: "window" }>["orderBy"]): Wanted["order"] | null {
  const order: Array<Wanted["order"][number]> = [];
  for (const { expr, direction, collation } of orderBy) {
    if (expr.op !== "column" || !byteCollation(collation)) return null;
    order.push({ index: expr.index, descending: direction === "desc" });
  }
  return order;
}

function ofAggregate(node: Extract<Rel, { op: "aggregate" }>, builder: PlanBuilder): Rel {
  const extreme = extremeColumn(node);
  if (extreme === null) return node;
  const input = within(
    node.input,
    {
      rows: 1,
      held: node.groupBy,
      order: [{ index: extreme.index, descending: extreme.end === "highest" }],
      ties: false,
    },
    builder,
  );
  return input === null ? node : { ...node, input };
}

function ofRank(node: Extract<Rel, { op: "filter" }>, builder: PlanBuilder): Rel {
  let window: Rel = node.input;
  while (window.op === "project") window = window.input;
  // A second function counts or reads the rows left out.
  if (window.op !== "window" || window.functions.length !== 1) return node;
  if (window.functions[0]?.fn !== "row_number") return node;
  const order = sortColumns(window.orderBy);
  const rows = rankLimit(node, window);
  if (order === null || rows === null || rows < 1) return node;
  const input = within(
    window.input,
    { rows, held: window.partitionBy, order, ties: true },
    builder,
  );
  if (input === null) return node;
  const replaced: Rel = { ...window, input };
  const rebuild = (below: Rel): Rel => (below === window ? replaced : mapInputs(below, rebuild));
  return { ...node, input: rebuild(node.input) };
}

/** `rel` with the lookups told of which only the ends of each key's rows are used. */
export function markKeyEnds(rel: Rel, builder: PlanBuilder): Rel {
  const node =
    rel.op === "aggregate"
      ? ofAggregate(rel, builder)
      : rel.op === "filter"
        ? ofRank(rel, builder)
        : rel;
  return mapInputs(node, (input) => markKeyEnds(input, builder));
}
