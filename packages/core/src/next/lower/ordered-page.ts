/**
 * Pages read in index order.
 *
 *     SELECT * FROM messages WHERE chat = 7 ORDER BY at DESC, id LIMIT 50
 *
 * With an index on `(chat, at)`, or on `at`, the page's rows lie at one end of an index range. The
 * plan stays a top-N sort over the table's source; where its order is an index's, the source is
 * told so (`OrderedPage`, ir.ts). It may then read just that end (exec/ordered-page.ts), and
 * otherwise reads every row as before. Which one is cheaper is known only while running: it
 * depends on how many rows the other conditions refuse.
 *
 * ## Which index
 * Its leading columns are held equal by the conditions, and the ones after them are the sort's
 * keys in order. The sort may have more keys: rows that tie on the index's are all read, and the
 * sort orders them. Range conditions on the first sort key bound the read, which is what makes
 * keyset paging (`(at, id) < ($1, $2)`) cost the same on every page.
 *
 * `max(at)` and `min(at)` are the first row of such an order, and read as one.
 *
 * Indexes hold no row with a NULL in one of their columns. Such a row must be ruled out by the
 * conditions, or sort last by the first key.
 */
import type { IndexDef, TableDef } from "../access/catalog.js";
import { ftsExpression } from "../ir/fts-expression.js";
import type { IndexBound, OrderedPage, Rel, ScalarExpr, SortKey, WindowCall } from "../ir/ir.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { byteCollation, factsOf, type Facts, type KeyBound } from "./access-path.js";
import { isPureNonVolatileExpr } from "./aggregate-pushdown.js";
import type { Typed } from "./coerce.js";
import { integerLiteralValue } from "./literals.js";
import { column, columnsIn, EQUALS, mapColumns, type PlanBuilder } from "./plan.js";
import { conjunctsOf, identity, mapInputs } from "./tree.js";

/** What a page is of: a top-N sort, or as much of one. */
type Order = Pick<Extract<Rel, { op: "sort" }>, "input" | "keys" | "limit" | "offset" | "withTies">;
type Source = Extract<Rel, { op: "scan" | "indexRange" | "keyLookup" }>;
type IndexSource = Exclude<Source, { op: "scan" }>;

const BOOL = { kind: "bool" } as const;

/** What a page reads: `source`'s rows that satisfy `conditions`, by `keys`, both over its columns. */
interface Shape {
  readonly source: Source;
  /** The sort's keys up to the first one that is no column of `source`. */
  readonly keys: ReadonlyArray<SortKey & { readonly position: number }>;
  readonly conditions: readonly ScalarExpr[];
}

function shapeOf(sort: Order): Shape | null {
  let keys: Array<SortKey & { position: number }> = [];
  for (const key of sort.keys) {
    if (key.expr.op !== "column") break;
    keys.push({ ...key, position: key.expr.index });
  }
  let node = sort.input;
  for (; node.op === "project"; node = node.input) {
    const { exprs } = node;
    const below: typeof keys = [];
    for (const key of keys) {
      const expr = exprs[key.position];
      if (expr?.op !== "column") break;
      below.push({ ...key, position: expr.index });
    }
    keys = below;
  }
  const conditions = node.op === "filter" ? [...conjunctsOf(node.predicate)] : [];
  if (node.op === "filter") node = node.input;
  if (
    keys.length === 0 ||
    (node.op !== "scan" && node.op !== "indexRange" && node.op !== "keyLookup")
  )
    return null;
  if (node.op === "scan") {
    if (node.runtimeFilters.length > 0) return null;
    for (const condition of conjunctsOf(node.filter)) conditions.push(condition);
  }
  return { source: node, keys, conditions };
}

/**
 * Reconstructs the conditions an `indexRange` or `keyLookup` enforces over the columns resolved by
 * `keyColumn`; returns null when keys/bounds do not map to those columns (or `nullArrayReadsAll`).
 */
export function extractIndexConditions(
  source: IndexSource,
  keyColumn: (at: number) => ScalarExpr | null,
  onConstrained?: (at: number) => void,
): ScalarExpr[] | null {
  const conditions: ScalarExpr[] = [];
  const compare = (at: number, cmp: "=" | "<" | "<=" | ">" | ">=", key: ScalarExpr): boolean => {
    const left = keyColumn(at);
    if (left === null) return false;
    onConstrained?.(at);
    conditions.push({ op: "compare", cmp, left, right: key, collation: null, type: BOOL });
    return true;
  };
  if (source.op === "keyLookup") {
    const [first = []] = source.keys;
    if (source.nullArrayReadsAll === true) return null;
    const several = source.arrayKeys === undefined && source.keys.length > 1;
    // Several keys that differ in their last part only: a list of values for its column.
    const prefix = several ? first.slice(0, -1) : first;
    if (!prefix.every((key, at) => compare(at, "=", key))) return null;
    const last = keyColumn(prefix.length);
    if (source.arrayKeys !== undefined) {
      if (last === null) return null;
      onConstrained?.(prefix.length);
      const args = [last, source.arrayKeys, EQUALS];
      conditions.push({ op: "call", fn: "array_any", args, type: BOOL });
    } else if (several) {
      const list: ScalarExpr[] = [];
      for (const tuple of source.keys) {
        const key = tuple[prefix.length];
        if (key === undefined || prefix.some((expr, at) => expr !== tuple[at])) return null;
        list.push(key);
      }
      if (last === null) return null;
      onConstrained?.(prefix.length);
      conditions.push({
        op: "inList",
        arg: last,
        list,
        negated: false,
        collation: null,
        type: BOOL,
      });
    }
    return conditions;
  }
  const lower = source.lower?.keys ?? [];
  const upper = source.upper?.keys ?? [];
  let equal = 0;
  for (; equal < Math.min(lower.length, upper.length); equal++) {
    const [low, high] = [lower[equal], upper[equal]];
    if (low === undefined || high === undefined || identity(low) !== identity(high)) break;
    if (!compare(equal, "=", low)) return null;
  }
  // Both ends exclude the key they share: the range is empty, not a set of equal rows.
  if (equal === lower.length && source.lower?.inclusive === false) return null;
  if (equal === upper.length && source.upper?.inclusive === false) return null;
  for (const [keys, cmp, inclusive] of [
    [lower, ">", source.lower?.inclusive],
    [upper, "<", source.upper?.inclusive],
  ] as const) {
    if (keys.length > equal + 1) return null;
    const key = keys[equal];
    if (key !== undefined && !compare(equal, inclusive === true ? `${cmp}=` : cmp, key))
      return null;
  }
  return conditions;
}

/** The conditions `source`'s keys or bounds stand for, over its columns; null when they are not a column's. */
function indexConditions(source: IndexSource, table: TableDef): readonly ScalarExpr[] | null {
  const index = table.indexes.find(({ id }) => id === source.indexId);
  return extractIndexConditions(source, (at) => {
    const position = source.columns.indexOf(index?.columnIds[at] ?? -1);
    const type = source.output[position]?.type;
    return type === undefined ? null : column(position, type);
  });
}

type Choice = Pick<
  OrderedPage,
  "indexId" | "lower" | "upper" | "descending" | "width" | "whole"
> & {
  /** Conditions the bounds already are. */
  readonly used: ReadonlySet<number>;
  /** Columns held equal, columns sorted by, and bounds: more is a shorter read. */
  readonly rank: readonly [number, number, number];
};

/** How `index` gives the order of `keys`, or null. */
function choiceOf(
  index: IndexDef,
  table: TableDef,
  source: Source,
  keys: Shape["keys"],
  facts: Facts,
): Choice | null {
  if (index.kind !== "ordered" || index.invalid === true) return null;
  const positions = index.columnIds.map((id) => source.columns.indexOf(id));
  const prefix: ScalarExpr[] = [];
  const used = new Set<number>();
  for (const position of positions) {
    const equal = facts.equal.get(position);
    if (equal === undefined) break;
    prefix.push(equal.key);
    used.add(equal.conjunct);
  }
  // A key held equal is the same in every row.
  const order = keys.filter(({ position }) => !facts.equal.has(position));
  const [first] = order;
  if (first === undefined) return null;
  let follows = 0;
  for (const key of order) {
    if (
      positions[prefix.length + follows] !== key.position ||
      key.direction !== first.direction ||
      !byteCollation(key.collation)
    )
      break;
    follows++;
  }
  if (follows === 0) return null;
  const mayLack = index.columnIds.filter((id, at) => {
    const position = positions[at] ?? -1;
    return (
      table.columns.find((candidate) => candidate.id === id)?.nullable !== false &&
      !facts.nonNull.has(position) &&
      !facts.equal.has(position)
    );
  });
  const whole = mayLack.length === 0;
  if (
    !whole &&
    (first.nulls !== "last" || mayLack.some((id) => id !== index.columnIds[prefix.length]))
  )
    return null;
  const bound = (range: KeyBound | undefined): IndexBound | null => {
    if (range?.conjunct != null) used.add(range.conjunct);
    return prefix.length === 0 && range === undefined
      ? null
      : {
          keys: range === undefined ? prefix : [...prefix, range.key],
          inclusive: range?.inclusive ?? true,
        };
  };
  const low = facts.lower.get(first.position);
  const high = facts.upper.get(first.position);
  return {
    indexId: index.id,
    lower: bound(low),
    upper: bound(high),
    descending: first.direction === "desc",
    width: prefix.length + follows,
    whole,
    used,
    rank: [prefix.length, follows, Number(low !== undefined) + Number(high !== undefined)],
  };
}

function better(a: Choice, b: Choice | null): boolean {
  if (b === null) return true;
  for (const [at, value] of a.rank.entries()) {
    const other = b.rank[at] ?? 0;
    if (value !== other) return value > other;
  }
  return false;
}

/** `sort`'s source told of the index that has its order, or null. */
function pageOf(
  sort: Order,
  builder: PlanBuilder,
  bothEnds = false,
): { source: Source; page: OrderedPage } | null {
  const { limit, offset } = sort;
  if (limit === null || sort.withTies || (limit.kind === "const" && limit.value > BATCH_ROWS))
    return null;
  const shape = shapeOf(sort);
  if (shape === null) return null;
  const { source, keys } = shape;
  const table = builder.catalog.table(source.tableId);
  if (table === undefined || source.columns.some((id) => id < 0)) return null;
  const bounds = source.op === "scan" ? [] : indexConditions(source, table);
  if (bounds === null) return null;
  const conditions = [...bounds, ...shape.conditions];
  if (!conditions.every(scanTests)) return null;
  const facts = factsOf(conditions.map((expr): Typed => ({ expr, nullable: true, big: false })));
  // A source that reads an index range is cheap already: only a page of that range can beat it.
  // Where the range holds many rows after all, and a scan would stand in for it, any page can.
  let best: Choice | null = null;
  let later: Choice | null = null;
  for (const index of table.indexes) {
    const choice = choiceOf(index, table, source, keys, facts);
    if (choice === null) continue;
    if (bounds.every((_, at) => choice.used.has(at))) {
      if (better(choice, best)) best = choice;
    } else if (better(choice, later)) later = choice;
  }
  const instead = best === null;
  best ??= later;
  if (best === null) return null;
  const { used, indexId, lower, upper, descending, width, whole } = best;
  const rest = conditions.filter((_, at) => !used.has(at));
  const read = [...new Set(rest.flatMap((expr) => [...columnsIn(expr)]))];
  const over = rest.map((expr) => mapColumns(expr, (index) => read.indexOf(index)));
  const [only] = over;
  return {
    source,
    page: {
      id: builder.id(),
      limit,
      offset,
      indexId,
      lower,
      upper,
      descending,
      ...(bothEnds ? { bothEnds } : {}),
      width,
      whole,
      residual:
        only === undefined
          ? null
          : over.length === 1
            ? only
            : { op: "and", args: over, type: BOOL },
      columns: read.map((position) => source.columns[position] ?? -1),
      ...(instead ? { instead } : {}),
    },
  };
}

const NO_SLOTS: ReadonlySet<number> = new Set();
/**
 * Whether a page walk can test `condition`. Full-text conditions need their own workspace;
 * variable JSON/text conditions are evaluated via `RowExpressionHost` in `exec/ordered-page.ts`.
 */
const scanTests = (condition: ScalarExpr) =>
  isPureNonVolatileExpr(condition, NO_SLOTS) && !ftsExpression(condition);

/** Follows a column reference through `project` chains to the underlying column index, or null. */
function underlyingColumn(node: Rel, index: number): number | null {
  let at = index;
  for (let cur = node; cur.op === "project"; cur = cur.input) {
    const expr = cur.exprs[at];
    if (expr?.op !== "column") return null;
    at = expr.index;
  }
  return at;
}

/** `min(x)`, `max(x)`, or both together on one column, as the first row(s) of its index order. */
function extremeOf(
  node: Extract<Rel, { op: "aggregate" }>,
): { order: Order; bothEnds: boolean } | null {
  const [first] = node.aggregates;
  const arg = first?.args[0];
  if (
    node.groupBy.length > 0 ||
    node.groupingSets !== null ||
    first === undefined ||
    (first.fn !== "min" && first.fn !== "max") ||
    arg?.op !== "column"
  )
    return null;
  const base = underlyingColumn(node.input, arg.index);
  if (
    base === null ||
    !node.aggregates.every(
      (call) =>
        (call.fn === "min" || call.fn === "max") &&
        call.filter === null &&
        call.args[0]?.op === "column" &&
        underlyingColumn(node.input, call.args[0].index) === base,
    )
  )
    return null;
  const hasMin = node.aggregates.some((call) => call.fn === "min");
  const hasMax = node.aggregates.some((call) => call.fn === "max");
  const direction = hasMin ? "asc" : "desc";
  return {
    order: {
      input: node.input,
      keys: [{ expr: arg, direction, nulls: "last", collation: null }],
      limit: { kind: "const", value: 1 },
      offset: null,
      withTies: false,
    },
    bothEnds: hasMin && hasMax,
  };
}

const SAFE_RANKING: ReadonlySet<string> = new Set(["row_number", "rank", "dense_rank"]);
const LOOKAHEAD_WINDOW: ReadonlySet<string> = new Set([
  "percent_rank",
  "cume_dist",
  "ntile",
  "lead",
  "last_value",
  "nth_value",
]);

/** Whether `call`'s value for a row never depends on rows after that row's peer group. */
function windowCallNoLookahead(call: WindowCall, hasOrderBy: boolean): boolean {
  if (SAFE_RANKING.has(call.fn)) return true;
  if (LOOKAHEAD_WINDOW.has(call.fn)) return false;
  if (call.fn === "lag") {
    if (call.args.length <= 1) return true;
    const offset = call.args[1];
    if (offset === undefined) return true;
    const value = integerLiteralValue(offset);
    return value !== null && value >= 0n;
  }
  if (call.frame === null) return hasOrderBy;
  return (
    call.frame.start.kind !== "following" &&
    call.frame.start.kind !== "unbounded-following" &&
    call.frame.end.kind !== "following" &&
    call.frame.end.kind !== "unbounded-following"
  );
}

function sameSortKey(a: SortKey, b: SortKey, input: Rel): boolean {
  if (
    a.direction !== b.direction ||
    a.nulls !== b.nulls ||
    a.collation !== b.collation ||
    a.expr.op !== "column" ||
    b.expr.op !== "column"
  )
    return false;
  const aBase = underlyingColumn(input, a.expr.index);
  return aBase !== null && aBase === underlyingColumn(input, b.expr.index);
}

/**
 * A top-N sort directly over a window whose order matches the sort: an index walk for the
 * window's input needs only the page (plus ties on the walked prefix). When any window function
 * may look past the current peer group, only complete partitions (the PARTITION BY prefix) may
 * be cut.
 */
function windowOrderOf(sort: Extract<Rel, { op: "sort" }>): Order | null {
  if (sort.limit === null || sort.withTies) return null;
  let keys: SortKey[] = [];
  for (const key of sort.keys) {
    if (key.expr.op !== "column") break;
    keys.push(key);
  }
  let node = sort.input;
  for (; node.op === "project"; node = node.input) {
    const { exprs } = node;
    const below: SortKey[] = [];
    for (const key of keys) {
      if (key.expr.op !== "column") break;
      const expr = exprs[key.expr.index];
      if (expr?.op !== "column") break;
      below.push({ ...key, expr });
    }
    keys = below;
  }
  if (node.op !== "window" || keys.length === 0) return null;
  const inputCols = node.input.output.length;
  const inputKeys: SortKey[] = [];
  for (const key of keys) {
    if (key.expr.op !== "column" || key.expr.index >= inputCols) break;
    inputKeys.push(key);
  }
  if (inputKeys.length === 0) return null;

  const partSet = new Set<number>();
  for (const col of node.partitionBy) {
    const base = underlyingColumn(node.input, col);
    if (base === null) return null;
    partSet.add(base);
  }
  const seenPart = new Set<number>();
  let at = 0;
  while (at < inputKeys.length && seenPart.size < partSet.size) {
    const key = inputKeys[at];
    if (key?.expr.op !== "column") break;
    const base = underlyingColumn(node.input, key.expr.index);
    if (base === null || !partSet.has(base)) break;
    if (seenPart.has(base)) return null;
    seenPart.add(base);
    at++;
  }
  if (at === 0 && partSet.size > 0) return null;
  let walked = at;
  if (seenPart.size === partSet.size) {
    const canCutPartition = node.functions.every((call) =>
      windowCallNoLookahead(call, node.orderBy.length > 0),
    );
    if (canCutPartition) {
      let ordAt = 0;
      while (walked < inputKeys.length && ordAt < node.orderBy.length) {
        const sk = inputKeys[walked];
        const wk = node.orderBy[ordAt];
        if (sk === undefined || wk === undefined || !sameSortKey(sk, wk, node.input)) break;
        walked++;
        ordAt++;
      }
      if (partSet.size === 0 && ordAt === 0) return null;
    } else if (partSet.size === 0) {
      return null;
    }
  }
  if (walked === 0) return null;
  return {
    input: node.input,
    keys: inputKeys.slice(0, walked),
    limit: sort.limit,
    offset: sort.offset,
    withTies: false,
  };
}

/** `rel` with the sources marked whose rows one page of an index holds. */
export function orderedPages(rel: Rel, builder: PlanBuilder): Rel {
  // These run a part again for new parameter values (`QueryRuntime.bounds` is read once).
  if (rel.op === "recursive" || rel.op === "apply")
    return mapInputs(rel, (input, at) => (at === 0 ? orderedPages(input, builder) : input));
  const extreme = rel.op === "aggregate" ? extremeOf(rel) : null;
  const order = rel.op === "sort" ? rel : (extreme?.order ?? null);
  let found = order === null ? null : pageOf(order, builder, extreme?.bothEnds ?? false);
  if (found === null && rel.op === "sort") {
    const windowOrder = windowOrderOf(rel);
    if (windowOrder !== null) found = pageOf(windowOrder, builder);
  }
  if (found === null) return mapInputs(rel, (input) => orderedPages(input, builder));
  const { source, page } = found;
  const mark = (node: Rel): Rel => (node === source ? { ...source, page } : mapInputs(node, mark));
  return mark(rel);
}
