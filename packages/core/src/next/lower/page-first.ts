/**
 * Page first: work proportional to the page a query returns.
 *
 * `SELECT g.id, (SELECT count(*) FROM t WHERE t.grp = g.id) FROM g ORDER BY g.name LIMIT 50`
 * lowers to `limit(g LEFT JOIN (t grouped by grp))`: every group is built and every parent
 * joined, then 50 rows are kept. These rewrites over the typed IR make it read what 50 rows need.
 *
 * ## 1. The LIMIT moves under joins that keep their outer side one for one
 * A join keeps its probe side one for one when each probe row gives exactly one output row: a
 * LEFT JOIN whose build side holds at most one row per key (a grouping by the key, a unique
 * index, a single row), a mark join, or a join without a condition to an ungrouped aggregate's
 * one row. LIMIT and OFFSET count rows only, so the same rows are kept below such a join; so are
 * a top-N's, when its sort keys read the outer side only (WITH TIES included: peers are decided by
 * those keys). A filter, a DISTINCT, an aggregate or a window in between stops the move, and so
 * does a sort key that reads the joined side.
 *
 * What a projection above the join computes is then computed for the page only. PostgreSQL also
 * evaluates a select list for the rows OFFSET skips, and a cheap one before the sort of an ORDER
 * BY. An expression over the outer side that may raise is therefore computed below the OFFSET or
 * the sort, where it still sees those rows. A subquery's value is not computed for a skipped row,
 * so the errors only a skipped row's subquery would raise are not raised; a returned row's always
 * are.
 *
 * ## 2. The page's keys reach the inner side
 * `page LEFT JOIN R ON key` becomes `R RIGHT JOIN page`: the same rows, but the page is the hash
 * table, so it is complete before `R` starts. The join fills a parameter slot with the page's
 * distinct keys (`JoinRel.keySlots`), and `R` reads it as `key = ANY(slot)`: a scan filter or an
 * index lookup (`restrict`). A key outside the slot matches no page row, so a row of `R` with that
 * key cannot reach the output. The filter moves below a grouping by the key, a window partitioned
 * by it, and through an inner join's equality to its other side. A LEFT JOIN met on the way has a
 * restricted outer side itself, and is turned around in the same way (`jsonArrayFrom` inside
 * `jsonArrayFrom`). So is an inner join whose other side has no key of the page.
 *
 * Where a statement has several subqueries that filter, the rows of each are computed once, whole,
 * for all that read them (engine/optimizer.ts `shareRows`). A page needs few of them, so an inner
 * side that reads such rows gets a copy of their query (`#withQueries`). What reads all rows still
 * shares them. Where the copies would be too large for the memory cap (`fewCopies`), no side gets any:
 * one that computes the rows whole is enough to make the others' copies more work.
 *
 * A right join emits in `R`'s order, so the page rows carry their position (`row_number`) and one
 * sort by it above the joins restores the order the statement had.
 *
 * ## 3. A LEFT JOIN with several matches
 * It repeats an outer row, but never drops one: the page's rows come from the first
 * `LIMIT + OFFSET` outer rows. The outer side is cut to those, with every row that ties with the
 * last one unless other sort keys follow that tell them apart, and the page itself stays above the
 * join (`Cut`). Where rows tie on ORDER BY, SQL promises no order, but one page after another must
 * not repeat a row: the outer rows are numbered, and their number is the last sort key. It holds up
 * to `PAGE_MAX_ROWS`; past it the plan joins every row, and ties fall another way.
 *
 * ## 4. A join or a filter that drops rows
 * How many outer rows a page of an inner join needs is not known before. The plan is tried on
 * twice as many as the page has and 32 more (`PageAttempt`), as a plan that the page's projection
 * names. When it gives a whole page, or there were no more outer rows, its rows are the page
 * (exec/page-attempt.ts `isWhole`). Otherwise the page runs as if nothing had been tried, which
 * costs what the attempt read. It is not tried on tables below `ATTEMPT_ROWS`, nor when no join
 * could look its inner rows up by the outer rows' keys.
 *
 * ## What is never rewritten
 * Volatile plans, writes, init plans, recursive steps: how often and in which order they evaluate
 * is observable, or their slots belong to another program.
 */
import { mint } from "../../engine/minted-names.js";
import type { TableDef } from "../access/catalog.js";
import type {
  AggregateCall,
  Bound,
  OutputColumn,
  PhysicalPlan,
  Rel,
  ScalarExpr,
  SortKey,
} from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { accessPath, estimatedDistinct } from "./access-path.js";
import { atMostOneMatch, isNonThrowingPureExpr } from "./aggregate-pushdown.js";
import { withoutKept } from "./kept-errors.js";
import { extractIndexConditions } from "./ordered-page.js";
import type { Typed } from "./coerce.js";
import { rowsOf, swapped } from "./nearest-rows.js";
import { at, column, columnsIn, EQUALS, mapColumns, TableRead, type PlanBuilder } from "./plan.js";
import { mapInputs } from "./tree.js";

type JoinRel = Extract<Rel, { op: "join" }>;
type FilterRel = Extract<Rel, { op: "filter" }>;
type PageRel = Extract<Rel, { op: "limit" | "sort" }>;
type Attempt = NonNullable<PhysicalPlan["pageAttempts"]>[number];

const BOOL: PhysicalType = { kind: "bool" };
const INT8: PhysicalType = { kind: "int64" };

/**
 * A constant LIMIT above this is not a page: its joins keep their build side. A parameter's value
 * is not known here; the join decides at run time whether its keys are few enough to filter by.
 */
const PAGE_MAX_ROWS = 4096;
/** Rows of the largest relation from which a page of joins that may drop rows is tried first. */
const ATTEMPT_ROWS = 5000;
/** Rows that tie on a page's leading sort key above which a page is not cut by that key alone. */
const MANY_TIES = 1024;

/**
 * The memory for each operator that copies of shared subqueries add to a plan. An operator has
 * buffers of up to about this size, and copies must not take the memory that the plan runs in: two
 * or three subqueries that filter a page add 30 to 50 operators, four add 100 to 140.
 */
const BYTES_PER_COPIED_OPERATOR = 1024 * 1024;
/** The operators that copies may add under any cap: each takes time to plan and to start too. */
const MAX_COPIED_OPERATORS = 256;

/** Types the key slot can hold and `= ANY` compares exactly as the join's `=` does. */
function slotKeyType(type: PhysicalType): boolean {
  switch (type.kind) {
    case "int32":
    case "int64":
    case "date":
    case "timestamp":
    case "uuid":
      return true;
    case "text":
      return type.fixed !== true;
    default:
      return false;
  }
}

function sameExpr(a: ScalarExpr, b: ScalarExpr): boolean {
  if (a.op === "column") return b.op === "column" && a.index === b.index;
  return (
    a.op === "cast" &&
    b.op === "cast" &&
    samePhysicalType(a.type, b.type) &&
    sameExpr(a.input, b.input)
  );
}

/** A column, or a widening integer cast of one: evaluating it on any row is free and never raises. */
function keyExpr(expr: ScalarExpr): boolean {
  if (expr.op === "column") return true;
  return (
    expr.op === "cast" &&
    expr.type.kind === "int64" &&
    expr.input.op === "column" &&
    expr.input.type.kind === "int32"
  );
}

function mayBeNull(expr: ScalarExpr, input: readonly OutputColumn[]): boolean {
  return [...columnsIn(expr)].some((index) => input[index]?.nullable !== false);
}

interface TableColumn {
  readonly table: TableDef;
  readonly column: TableDef["columns"][number];
  /** A row of the table may be there more than once. */
  readonly repeats: boolean;
}

/** The predicate a restricted relation's rows must meet, over that relation's output. */
interface KeyFilter {
  readonly key: ScalarExpr;
  readonly slot: number;
  /** A NULL key can match (IS NOT DISTINCT FROM against a page that may hold NULL). */
  readonly keepNull: boolean;
}

function keysParam({ key, slot }: KeyFilter): ScalarExpr {
  return { op: "param", slot, type: { kind: "array", element: key.type } };
}

function anyKey(filter: KeyFilter): ScalarExpr {
  return {
    op: "call",
    fn: "array_any",
    args: [filter.key, keysParam(filter), EQUALS],
    type: BOOL,
  };
}

/** `key = ANY(slot)`; true for every row when the join left the slot NULL (`JoinRel.keySlots`). */
function predicateOf(filter: KeyFilter): ScalarExpr {
  const isNull = (arg: ScalarExpr): ScalarExpr => ({
    op: "isNull",
    negated: false,
    arg,
    type: BOOL,
  });
  return {
    op: "or",
    args: [
      anyKey(filter),
      isNull(keysParam(filter)),
      ...(filter.keepNull ? [isNull(filter.key)] : []),
    ],
    type: BOOL,
  };
}

/** Whether `calls` give the same values whatever order their rows arrive in. */
function orderFree(calls: readonly AggregateCall[]): boolean {
  return calls.every((call) => {
    if (call.orderBy.length > 0) return true;
    switch (call.fn) {
      case "count_star":
      case "count":
      case "min":
      case "max":
      case "bool_and":
      case "bool_or":
      case "single_value":
      case "percentile_cont":
      case "percentile_disc":
        return true;
      case "sum":
        return call.args[0]?.type.kind.startsWith("int") === true;
      default:
        return false;
    }
  });
}

/** One key pair of a join: `left` over its left output, `right` over its right output. */
interface KeyPair {
  readonly left: ScalarExpr;
  readonly right: ScalarExpr;
  readonly nullSafe: boolean;
}

/** The relation a page was pushed into, and where the original columns now are. */
interface Pushed {
  readonly rel: Rel;
  /** Position in `rel` of each column of the original relation. */
  readonly map: readonly number[];
  /** Position in `rel` of each carried expression. */
  readonly carried: readonly number[];
  /** Position of the page row's ordinal, once a join was turned around. */
  readonly ordinal: number | null;
  /** The operator that numbers the page's rows. */
  readonly outer: number | null;
}

/** Which joins and filters a page may move below. */
type Crossing = (rel: JoinRel | FilterRel) => boolean;

/** A page over fewer outer rows, of which `outer` gives `limit`. */
interface Narrowed {
  readonly rel: Rel;
  readonly outer: number;
  readonly limit: Bound;
}

/** A page on its way below the joins that it `crosses`. */
interface Cut {
  readonly page: PageRel;
  readonly crosses: Crossing;
  /** Its rows are numbered: a join's output has to be put back in their order. */
  readonly numbered: boolean;
}

class PageFirst {
  readonly #builder: PlanBuilder;
  readonly #initSlots: ReadonlySet<number>;
  readonly #keySlots: Set<number>;
  /** Pages that stay as they are. */
  readonly #settled = new WeakSet<Rel>();
  /** Windows that number rows for their order alone: it stays when some of the rows are left out. */
  readonly #positions = new WeakSet<Rel>();
  /** The queries of the shared subqueries by slot; none if their copies would be large. */
  readonly #queries: ReadonlyMap<number, Rel>;
  readonly attempts: Attempt[] = [];
  constructor(
    root: Rel,
    builder: PlanBuilder,
    initSlots: ReadonlySet<number>,
    keySlots: Set<number>,
    sharedQueries: ReadonlyMap<number, Rel>,
  ) {
    this.#queries = fewCopies(root, sharedQueries, builder.capBytes) ? sharedQueries : new Map();
    this.#builder = builder;
    this.#initSlots = initSlots;
    this.#keySlots = keySlots;
  }

  rewrite(rel: Rel): Rel {
    const node =
      (rel.op === "limit" || rel.op === "sort") && rel.limit !== null
        ? (this.#page(rel) ?? rel)
        : rel;
    switch (node.op) {
      case "filter":
      case "project":
      case "aggregate":
      case "window":
      case "sort":
      case "limit":
      case "distinct": {
        const input = this.rewrite(node.input);
        return input === node.input ? node : { ...node, input };
      }
      case "join": {
        const left = this.rewrite(node.left);
        const right = this.rewrite(node.right);
        return left === node.left && right === node.right ? node : { ...node, left, right };
      }
      case "setOp": {
        const inputs = node.inputs.map((input) => this.rewrite(input));
        return inputs.every((input, k) => input === node.inputs[k]) ? node : { ...node, inputs };
      }
      default:
        return node;
    }
  }

  // ---- 1. The LIMIT below the joins ----

  #page(page: PageRel): Rel | null {
    if (page.limit === null || (page.limit.kind === "const" && page.limit.value === 0)) return null;
    if (this.#settled.has(page)) return null;
    return this.#moved(page) ?? this.#overLeftJoins(page) ?? this.#attempted(page);
  }

  /** The page below the joins that keep their outer side one for one. */
  #moved(page: PageRel): Rel | null {
    if (!crossesJoin(page.input, this.#keepsLeft)) return null;
    const pushed = this.#push(
      page.input,
      // Without an ORDER BY no order is owed.
      { page, crosses: this.#keepsLeft, numbered: page.op === "sort" && !oneRowPage(page) },
      keysOf(page).map((key) => key.expr),
    );
    if (pushed === null) return null;
    let rel = pushed.rel;
    if (pushed.ordinal !== null) rel = this.#sortBy(rel, pushed.ordinal);
    return this.#take(rel, pushed.map, page.output);
  }

  /**
   * A LEFT JOIN gives each outer row at least once, so the first `limit + offset` of them give the
   * whole page.
   */
  #overLeftJoins(page: PageRel): Rel | null {
    const crosses: Crossing = (rel) =>
      this.#keepsLeft(rel) || (rel.op === "join" && rel.kind === "left");
    return this.#narrowed(page, crosses, 1, 0)?.rel ?? null;
  }

  /**
   * An inner join and a filter may drop outer rows, so how many of them a page needs is known only
   * once it is there. The page keeps its plan, and gets another one to try first, over somewhat
   * more outer rows than it has rows (`PhysicalPlan.pageAttempts`).
   */
  #attempted(page: PageRel): Rel | null {
    if (this.#builder.rowLocking !== undefined) return null;
    const input = this.#leftmost(page.input, keysOf(page)[0]?.expr ?? null);
    const read = this.#largest(input);
    if (read < ATTEMPT_ROWS) return null;
    const crosses: Crossing = (rel) =>
      this.#keepsLeft(rel) ||
      (rel.op === "filter"
        ? // A kept error is one of an outer row, which the page's own plan tests too.
          isNonThrowingPureExpr(withoutKept(rel.predicate), this.#initSlots)
        : rel.kind === "left" || (rel.kind === "inner" && rel.leftKeys.length > 0));
    const declared = this.#keySlots.size;
    const narrowed = this.#narrowed({ ...page, input }, crosses, 2, 32);
    // Without its keys in the inner side, the attempt would read as much as the page's own plan.
    if (narrowed === null || page.limit === null || this.#keySlots.size === declared) return null;
    const slot = this.#builder.slot({ kind: "bool" });
    this.attempts.push({
      slot,
      plan: narrowed.rel,
      attempt: { limit: page.limit, outer: narrowed.outer, outerLimit: narrowed.limit },
    });
    this.#settled.add(page);
    return {
      op: "project",
      id: this.#builder.id(),
      input: page,
      exprs: page.output.map(({ type }, index) => column(index, type)),
      output: page.output,
      attempt: slot,
    };
  }

  /** `rel` with a copy of each shared subquery where its rows are read. */
  #withQueries(rel: Rel): Rel {
    if (this.#queries.size === 0) return rel;
    const queryOf = (node: Rel): Rel | undefined =>
      node.op === "cteScan" ? this.#queries.get(node.slot) : undefined;
    // Each copy has operators of its own.
    const copy = (node: Rel): Rel => {
      const query = queryOf(node);
      return query === undefined
        ? { ...mapInputs(node, copy), id: this.#builder.id() }
        : copy(query);
    };
    const placed = (node: Rel): Rel =>
      queryOf(node) === undefined ? mapInputs(node, placed) : copy(node);
    return placed(rel);
  }

  /** `rel` with the side of each inner join on the left that `key`, or its outer side, comes from. */
  #leftmost(rel: Rel, key: ScalarExpr | null): Rel {
    if (key === null) return rel;
    if (rel.op === "project") {
      const below = this.#substitute(key, rel.exprs);
      return below === null ? rel : { ...rel, input: this.#leftmost(rel.input, below) };
    }
    if (rel.op === "filter") return { ...rel, input: this.#leftmost(rel.input, key) };
    if (rel.op !== "join") return rel;
    const width = rel.left.output.length;
    const reads = [...columnsIn(key)];
    if (reads.every((index) => index < width))
      return { ...rel, left: this.#leftmost(rel.left, key) };
    if (rel.kind !== "inner" || reads.some((index) => index < width)) return rel;
    const own = mapColumns(key, (index) => index - width);
    const turned = swapped({ ...rel, right: this.#leftmost(rel.right, own) });
    const other = rel.right.output.length;
    return this.#take(
      turned,
      rel.output.map((_, index) => (index < width ? index + other : index - width)),
      rel.output,
    );
  }

  /** Rows of the largest relation that `rel` joins, roughly. */
  #largest(rel: Rel): number {
    if (rel.op === "project" || rel.op === "filter" || rel.op === "window")
      return this.#largest(rel.input);
    if (rel.op === "join") return Math.max(this.#largest(rel.left), this.#largest(rel.right));
    this.#builder.dependsOnStatistics();
    return rowsOf(rel, this.#builder);
  }

  /**
   * The page where it was, over joins of only the first outer rows: `times` as many as there are
   * rows up to the page's end, and `plus` more. Sort keys of the joined side come after the outer
   * side's: every outer row that ties with the last one on those is then kept too.
   */
  #narrowed(page: PageRel, crosses: Crossing, times: number, plus: number): Narrowed | null {
    if (page.limit === null || !crossesJoin(page.input, crosses)) return null;
    const limit = pageEnd(page.limit, page.offset, times, plus);
    if (limit.kind === "const" && limit.value > PAGE_MAX_ROWS) return null;
    const keys = keysOf(page);
    const joined = joinedColumns(page.input, crosses);
    const inner = keys.findIndex((key) => [...columnsIn(key.expr)].some((k) => joined.has(k)));
    const outer = inner === -1 ? keys : keys.slice(0, inner);
    if (keys.length > 0 && outer.length === 0) return null;
    // Without a sort key of the joined side, any of the rows that tie will do.
    const ties = inner === -1 ? "none" : this.#ties(page.input, outer, crosses);
    if (ties === "many") return null;
    const { id, input, output } = page;
    const lower: PageRel =
      outer.length === 0
        ? { op: "limit", id, input, limit, offset: null, output }
        : {
            op: "sort",
            id,
            input,
            keys: outer,
            limit,
            offset: null,
            withTies: ties === "few" || (page.op === "sort" && page.withTies),
            output,
          };
    const pushed = this.#push(
      input,
      { page: lower, crosses, numbered: true },
      outer.map((key) => key.expr),
    );
    if (pushed?.ordinal == null || pushed.outer === null) return null;
    const moved = keys.map((key) => ({
      ...key,
      expr: mapColumns(key.expr, (index) => at(pushed.map, index)),
    }));
    const withTies = page.op === "sort" && page.withTies;
    const top: Rel = {
      op: "sort",
      id: this.#builder.id(),
      input: pushed.rel,
      // Rows that tie stay in the order of the outer rows, as in the pages before and after.
      keys: withTies ? moved : [...moved, ordinalKey(pushed.ordinal)],
      limit: page.limit,
      offset: page.offset,
      withTies,
      output: pushed.rel.output,
    };
    this.#settled.add(top);
    return { rel: this.#take(top, pushed.map, output), outer: pushed.outer, limit };
  }

  /** How many outer rows can tie on their sort keys `keys`. */
  #ties(input: Rel, keys: readonly SortKey[], crosses: Crossing): "none" | "few" | "many" {
    const sources = keys.map((key) => this.#tableColumn(input, key.expr, crosses));
    const [first] = sources;
    if (first == null) return "many";
    const { table, column: leading, repeats } = first;
    const sorted = sources.map((source) => (source?.table === table ? source.column.id : null));
    if (
      table.indexes.some(
        (index) =>
          index.unique &&
          index.kind === "ordered" &&
          index.columnIds.every(
            (id) =>
              sorted.includes(id) && table.columns.find((c) => c.id === id)?.nullable === false,
          ),
      )
    )
      return repeats ? "few" : "none";
    this.#builder.dependsOnStatistics();
    const distinct = estimatedDistinct(table, leading.id, this.#builder);
    if (distinct !== null)
      return this.#builder.rowsOf(table.id) / distinct <= MANY_TIES ? "few" : "many";
    // A column that an index has first tells rows apart, most likely.
    return leading.type.kind !== "bool" &&
      table.indexes.some(({ kind, columnIds }) => kind === "ordered" && columnIds[0] === leading.id)
      ? "few"
      : "many";
  }

  /**
   * The column of a table that `expr` over `rel` is, below the joins and filters it `crosses`.
   * `repeats`: a join below a filter that is not crossed is part of the outer rows, and may give a
   * row of the table more than once.
   */
  #tableColumn(
    rel: Rel,
    expr: ScalarExpr | null,
    crosses: Crossing,
    inOuter = false,
  ): TableColumn | null {
    if (expr?.op !== "column") return null;
    switch (rel.op) {
      case "project":
        return this.#tableColumn(rel.input, at(rel.exprs, expr.index), crosses, inOuter);
      case "filter":
        return this.#tableColumn(rel.input, expr, crosses, inOuter || !crosses(rel));
      case "join": {
        if (!crosses(rel) || expr.index >= rel.left.output.length) return null;
        const found = this.#tableColumn(rel.left, expr, crosses, inOuter);
        return found !== null && inOuter && !this.#keepsLeft(rel)
          ? { ...found, repeats: true }
          : found;
      }
      case "scan":
      case "indexRange":
      case "keyLookup": {
        const table = this.#builder.catalog.table(rel.tableId);
        const column = table?.columns.find(({ id }) => id === rel.columns[expr.index]);
        return table === undefined || column === undefined
          ? null
          : { table, column, repeats: false };
      }
      default:
        return null;
    }
  }

  readonly #keepsLeft: Crossing = (join) => {
    if (join.op === "filter") return false;
    if (join.kind === "mark") return true;
    if (join.kind === "left")
      return (
        oneRowAtMost(join.right) ||
        atMostOneMatch(join.right, pairsOf(join).pairs, this.#builder.catalog, this.#initSlots)
      );
    return (
      (join.kind === "cross" || join.kind === "inner") &&
      join.leftKeys.length === 0 &&
      join.residual === null &&
      exactlyOneRow(join.right)
    );
  };

  /**
   * `page` applied as deep in `rel` as it may go. `carry` are expressions over `rel`'s output the
   * page needs below (its sort keys, then what must be computed under the OFFSET). Null when one
   * of them reads a joined column.
   */
  #push(rel: Rel, cut: Cut, carry: readonly ScalarExpr[]): Pushed | null {
    const { page, crosses } = cut;
    if (rel.op === "project") {
      const joined = joinedColumns(rel.input, crosses);
      const outer = (expr: ScalarExpr) => ![...columnsIn(expr)].some((index) => joined.has(index));
      const below = carry.map((expr) => this.#substitute(expr, rel.exprs));
      if (below.some((expr) => expr === null || !outer(expr))) return null;
      const early: number[] = [];
      if (page.offset !== null || page.op === "sort")
        for (const [index, expr] of rel.exprs.entries())
          if (outer(expr) && !isNonThrowingPureExpr(withoutKept(expr), NO_SLOTS)) early.push(index);
      const pushed = this.#push(rel.input, cut, [
        ...(below as ScalarExpr[]),
        ...early.map((index) => at(rel.exprs, index)),
      ]);
      if (pushed === null) return null;
      const types = pushed.rel.output;
      const copy = (index: number): [ScalarExpr, OutputColumn] => {
        const source = at(types, index);
        return [column(index, source.type), source];
      };
      const exprs: ScalarExpr[] = [];
      const output: OutputColumn[] = [];
      for (const [index, expr] of rel.exprs.entries()) {
        const computed = early.indexOf(index);
        exprs.push(
          computed === -1
            ? mapColumns(expr, (from) => at(pushed.map, from))
            : copy(at(pushed.carried, carry.length + computed))[0],
        );
        output.push(at(rel.output, index));
      }
      const append = (index: number): number => {
        const [expr, shape] = copy(index);
        exprs.push(expr);
        output.push(shape);
        return exprs.length - 1;
      };
      const carried = pushed.carried.slice(0, carry.length).map(append);
      const ordinal = pushed.ordinal === null ? null : append(pushed.ordinal);
      return {
        rel: { op: "project", id: this.#builder.id(), input: pushed.rel, exprs, output },
        map: rel.exprs.map((_, index) => index),
        carried,
        ordinal,
        outer: pushed.outer,
      };
    }
    if (rel.op === "filter" && crosses(rel)) {
      const pushed = this.#push(rel.input, cut, carry);
      if (pushed === null) return null;
      const predicate = mapColumns(rel.predicate, (index) => at(pushed.map, index));
      const { output } = pushed.rel;
      return {
        ...pushed,
        rel: { op: "filter", id: this.#builder.id(), input: pushed.rel, predicate, output },
      };
    }
    if (rel.op === "join" && crosses(rel)) {
      const width = rel.left.output.length;
      if (carry.some((expr) => [...columnsIn(expr)].some((index) => index >= width))) return null;
      const pushed = this.#push(rel.left, cut, carry);
      if (pushed === null) return null;
      const small = page.limit?.kind !== "const" || page.limit.value <= PAGE_MAX_ROWS;
      const turned =
        small && (rel.kind === "left" || rel.kind === "inner")
          ? this.#turn(rel, pushed, cut.numbered || !oneRowPage(page), !this.#keepsLeft(rel))
          : null;
      return turned ?? this.#rejoin(rel, pushed);
    }
    return this.#base(rel, cut, carry);
  }

  /** The page itself: `page` over `rel`, with the carried expressions beside `rel`'s columns. */
  #base(rel: Rel, { page, numbered }: Cut, carry: readonly ScalarExpr[]): Pushed {
    const width = rel.output.length;
    const exprs = rel.output.map((col, index) => column(index, col.type));
    const output = [...rel.output];
    const carried = carry.map((expr) => {
      if (expr.op === "column") return expr.index;
      exprs.push(expr);
      output.push({ name: mint("page value", exprs.length), type: expr.type, nullable: true });
      return exprs.length - 1;
    });
    const input: Rel =
      exprs.length === width
        ? rel
        : { op: "project", id: this.#builder.id(), input: rel, exprs, output };
    const id = this.#builder.id();
    const limited: Rel =
      page.op === "limit"
        ? { ...page, id, input, output: input.output }
        : {
            ...page,
            id,
            input,
            keys: page.keys.map((key, index): SortKey => ({
              ...key,
              expr: column(at(carried, index), key.expr.type),
            })),
            output: input.output,
          };
    // A join emits the rows of a partition it spilled after the others, so an ORDER BY below it
    // is restored above it.
    const outer = numbered ? this.#numbered(limited) : null;
    return {
      rel: outer ?? limited,
      map: rel.output.map((_, index) => index),
      carried,
      ordinal: numbered ? limited.output.length : null,
      outer: outer?.id ?? null,
    };
  }

  /** `join` over the pushed page, its sides as they were. */
  #rejoin(join: JoinRel, page: Pushed): Pushed {
    const width = join.left.output.length;
    const shift = page.rel.output.length - width;
    const left = (index: number): number => at(page.map, index);
    const both = (index: number): number => (index < width ? left(index) : index + shift);
    const { keySlots: _, ...rest } = join;
    void _;
    return {
      rel: {
        ...rest,
        id: this.#builder.id(),
        left: page.rel,
        leftKeys: join.leftKeys.map((key) => mapColumns(key, left)),
        residual: join.residual === null ? null : mapColumns(join.residual, both),
        ...(join.filter === undefined || join.filter === null
          ? {}
          : { filter: mapColumns(join.filter, both) }),
        output: [...page.rel.output, ...join.output.slice(width)],
      },
      map: join.output.map((_col, index) => both(index)),
      carried: page.carried,
      ordinal: page.ordinal,
      outer: page.outer,
    };
  }

  // ---- 2. The page's keys in the inner side ----

  /**
   * `page LEFT JOIN right` as `right RIGHT JOIN page` (an inner join stays one) with the page's keys filtering `right`; null
   * when no key reaches a scan. `ordered`: the consumer sees the page's row order; `orderedRight`:
   * and the order of several matches of one page row.
   */
  #turn(join: JoinRel, page: Pushed, ordered: boolean, orderedRight: boolean): Pushed | null {
    const { pairs, rest } = pairsOf(join);
    const left = (index: number): number => at(page.map, index);
    if (pairs.length === 0) return null;
    let right = this.#withQueries(join.right);
    const keySlots: Array<{ readonly slot: number; readonly key: number }> = [];
    for (const [index, pair] of pairs.entries()) {
      if (
        !slotKeyType(pair.left.type) ||
        !samePhysicalType(pair.left.type, pair.right.type) ||
        !keyExpr(pair.right)
      )
        continue;
      const declared = this.#builder.slots.length;
      const slot = this.#builder.slot({ kind: "array", element: pair.left.type });
      const restricted = this.#restrict(
        right,
        {
          key: pair.right,
          slot,
          keepNull: pair.nullSafe && mayBeNull(pair.left, join.left.output),
        },
        orderedRight,
      );
      if (restricted === null) {
        // Nothing below was restricted, so nothing below declared a slot either: every declared
        // slot keeps a producer.
        this.#builder.slots.length = declared;
        continue;
      }
      right = restricted;
      this.#keySlots.add(slot);
      keySlots.push({ slot, key: index });
    }
    if (keySlots.length === 0) return null;
    let build = page.rel;
    let ordinal = page.ordinal;
    if (ordered && ordinal === null) {
      ordinal = build.output.length;
      build = this.#numbered(build);
    }
    const width = join.left.output.length;
    const probe = right.output.length;
    const both = (index: number): number => (index < width ? probe + left(index) : index - width);
    return {
      rel: {
        op: "join",
        id: this.#builder.id(),
        kind: join.kind === "inner" ? "inner" : "right",
        algorithm: "hash",
        left: right,
        right: build,
        leftKeys: pairs.map((pair) => pair.right),
        rightKeys: pairs.map((pair) => mapColumns(pair.left, left)),
        nullSafe: pairs.map((pair) => pair.nullSafe),
        residual: rest === null ? null : mapColumns(rest, both),
        publishes: [],
        keySlots,
        output: [...right.output.map((col) => ({ ...col, nullable: true })), ...build.output],
      },
      map: join.output.map((_, index) => both(index)),
      carried: page.carried.map((index) => probe + index),
      ordinal: ordinal === null ? null : probe + ordinal,
      outer: page.outer,
    };
  }

  /**
   * `rel` without the rows `filter` rejects, filtered below what computes them; null when the
   * filter cannot go below anything (the caller may still apply it above `rel`). The output keeps
   * its columns, and its row order when `ordered`.
   */
  #restrict(rel: Rel, filter: KeyFilter, ordered: boolean): Rel | null {
    const reads = columnsIn(filter.key);
    switch (rel.op) {
      case "scan":
        return this.#restrictScan(rel, filter);
      case "indexRange":
      case "keyLookup":
        return this.#restrictIndex(rel, filter);
      case "project": {
        const key = this.#substitute(filter.key, rel.exprs);
        if (key === null || !keyExpr(key)) return null;
        const input = this.#restrict(rel.input, { ...filter, key }, ordered);
        return input === null ? null : { ...rel, input };
      }
      case "filter": {
        const input = this.#restrict(rel.input, filter, ordered);
        return input === null ? null : { ...rel, input };
      }
      case "aggregate": {
        if (rel.groupingSets !== null || ![...reads].every((index) => index < rel.groupBy.length))
          return null;
        const key = mapColumns(filter.key, (index) => at(rel.groupBy, index));
        return {
          ...rel,
          input: this.#within(
            rel.input,
            { ...filter, key },
            !(orderFree(rel.aggregates) && !ordered),
          ),
        };
      }
      case "distinct":
        return { ...rel, input: this.#within(rel.input, filter, ordered) };
      case "window": {
        const positions =
          this.#positions.has(rel) && [...reads].every((index) => index < rel.input.output.length);
        if (!positions && ![...reads].every((index) => rel.partitionBy.includes(index)))
          return null;
        const window: Rel = { ...rel, input: this.#within(rel.input, filter, true) };
        if (positions) this.#positions.add(window);
        return window;
      }
      case "sort": {
        if (rel.limit !== null || rel.offset !== null) return null;
        return { ...rel, input: this.#within(rel.input, filter, true) };
      }
      case "setOp":
        return { ...rel, inputs: rel.inputs.map((input) => this.#within(input, filter, ordered)) };
      case "join":
        return this.#restrictJoin(rel, filter, ordered);
      default:
        return null;
    }
  }

  /** `rel` restricted by `filter`, by a filter directly above it when it cannot go lower. */
  #within(rel: Rel, filter: KeyFilter, ordered: boolean): Rel {
    return this.#restrict(rel, filter, ordered) ?? this.#filtered(rel, filter);
  }

  #filtered(input: Rel, filter: KeyFilter): Rel {
    const { output } = input;
    return { op: "filter", id: this.#builder.id(), input, predicate: predicateOf(filter), output };
  }

  #restrictScan(scan: Extract<Rel, { op: "scan" }>, filter: KeyFilter): Rel {
    const { filter: written } = scan;
    const typed = (first: ScalarExpr): Typed[] =>
      [first, ...(written === null ? [] : written.op === "and" ? written.args : [written])].map(
        (expr) => ({ expr, nullable: true, big: false }),
      );
    const table: TableDef | undefined = this.#builder.catalog.table(scan.tableId);
    if (table !== undefined && !scan.emitLocator && !filter.keepNull) {
      const read = new TableRead(table, "");
      for (const id of scan.columns) {
        const def = table.columns.find((candidate) => candidate.id === id);
        if (def !== undefined) read.use(def);
      }
      if (read.columns.length === scan.columns.length) {
        const { rel } = accessPath(read, typed(anyKey(filter)), this.#builder, false);
        const source = rel.op === "filter" ? rel.input : rel;
        // By the page's keys alone: with a NULL slot the lookup reads the whole table instead.
        if (
          source.op === "keyLookup" &&
          source.keys.length === 0 &&
          source.arrayKeys?.op === "param" &&
          source.arrayKeys.slot === filter.slot
        ) {
          const open: Rel = { ...source, nullArrayReadsAll: true, output: scan.output };
          return rel.op === "filter" ? { ...rel, input: open, output: scan.output } : open;
        }
      }
    }
    const conjuncts = typed(predicateOf(filter));
    return {
      ...scan,
      filter:
        conjuncts.length === 1
          ? at(conjuncts, 0).expr
          : { op: "and", args: conjuncts.map((typed) => typed.expr), type: BOOL },
    };
  }

  /**
   * Reconsiders an existing index access once the page's keys arrive: a low-cardinality range
   * (such as `status = 'paid'`) often loses to a key lookup by the page's distinct keys, or
   * combines with them on a composite index.
   */
  #restrictIndex(
    rel: Extract<Rel, { op: "indexRange" | "keyLookup" }>,
    filter: KeyFilter,
  ): Rel | null {
    if (rel.emitLocator === true) return null;
    // Another key of the page looks the rows up already: this one is tested on them, below any join.
    if (rel.op === "keyLookup" && rel.nullArrayReadsAll === true)
      return this.#filtered(rel, filter);
    if (filter.keepNull) return null;
    if (rel.op === "keyLookup") {
      if (rel.keys.length === 0 && rel.arrayKeys === undefined) return null;
    }
    const table: TableDef | undefined = this.#builder.catalog.table(rel.tableId);
    const index = table?.indexes.find(({ id }) => id === rel.indexId);
    if (table === undefined || index === undefined) return null;
    if (
      rel.op === "keyLookup" &&
      rel.arrayKeys === undefined &&
      rel.keys.length === 1 &&
      index.unique &&
      (rel.keys[0]?.length ?? 0) === index.columnIds.length
    )
      return null;
    const read = new TableRead(table, "");
    for (const id of rel.columns) {
      const def = table.columns.find((candidate) => candidate.id === id);
      if (def !== undefined) read.use(def);
    }
    if (read.columns.length !== rel.columns.length) return null;
    const conditions = indexConditionsFor(rel, table, index.columnIds, read);
    if (conditions === null) return null;
    const typed: Typed[] = [anyKey(filter), ...conditions].map((expr) => ({
      expr,
      nullable: true,
      big: false,
    }));
    let { rel: candidate } = accessPath(read, typed, this.#builder, false);
    let source = candidate.op === "filter" ? candidate.input : candidate;
    if (
      source.op !== "keyLookup" ||
      source.arrayKeys?.op !== "param" ||
      source.arrayKeys.slot !== filter.slot
    ) {
      // When the existing non-unique index had no column statistics (so it won only on the
      // default 0.005 equality guess, e.g. `status = 'paid'`), prefer a page-key lookup if one
      // passes `accessPath`'s array-lookup cost check.
      if (index.unique || this.#hasKnownIndexStats(rel, table, index.columnIds)) return null;
      const byKeys = accessPath(
        read,
        [{ expr: anyKey(filter), nullable: true, big: false }],
        this.#builder,
        false,
      ).rel;
      const keySource = byKeys.op === "filter" ? byKeys.input : byKeys;
      if (
        keySource.op !== "keyLookup" ||
        keySource.arrayKeys?.op !== "param" ||
        keySource.arrayKeys.slot !== filter.slot
      )
        return null;
      const extra: ScalarExpr[] = [
        ...(byKeys.op === "filter" ? [byKeys.predicate] : []),
        ...conditions,
      ];
      source = keySource;
      candidate =
        extra.length === 0
          ? keySource
          : {
              op: "filter",
              id: this.#builder.id(),
              input: keySource,
              predicate: extra.length === 1 ? at(extra, 0) : { op: "and", args: extra, type: BOOL },
              output: keySource.output,
            };
    }
    const fallbackRange =
      rel.op === "indexRange" && rel.indexId !== source.indexId
        ? {
            indexId: rel.indexId,
            lower: rel.lower,
            upper: rel.upper,
            ...(rel.equal === undefined ? {} : { equal: rel.equal }),
          }
        : undefined;
    const open: Rel = {
      ...source,
      nullArrayReadsAll: true,
      ...(fallbackRange === undefined ? {} : { fallbackRange }),
    };
    const rewritten: Rel = candidate.op === "filter" ? { ...candidate, input: open } : open;
    if (read.columns.length === rel.columns.length) {
      const alignedOpen: Rel = { ...open, output: rel.output };
      return candidate.op === "filter"
        ? { ...candidate, input: alignedOpen, output: rel.output }
        : alignedOpen;
    }
    return {
      op: "project",
      id: this.#builder.id(),
      input: rewritten,
      exprs: rel.output.map(({ type }, index) => column(index, type)),
      output: rel.output,
    };
  }

  /** Whether any constrained column of `rel`'s index has real cardinality/range statistics. */
  #hasKnownIndexStats(
    rel: Extract<Rel, { op: "indexRange" | "keyLookup" }>,
    table: TableDef,
    columnIds: readonly number[],
  ): boolean {
    const usedCount =
      rel.op === "keyLookup"
        ? (rel.keys[0]?.length ?? 0) + (rel.arrayKeys !== undefined ? 1 : 0)
        : Math.max(rel.lower?.keys.length ?? 0, rel.upper?.keys.length ?? 0);
    for (let i = 0; i < usedCount; i++) {
      const id = columnIds[i];
      if (id !== undefined && estimatedDistinct(table, id, this.#builder) !== null) return true;
    }
    return false;
  }

  #restrictJoin(join: JoinRel, filter: KeyFilter, ordered: boolean): Rel | null {
    const width = join.left.output.length;
    const onLeft = [...columnsIn(filter.key)].every((index) => index < width);
    if (join.kind === "left") {
      if (!onLeft) return null;
      const left = this.#restrict(join.left, filter, ordered);
      if (left === null) return null;
      return this.#turnRestricted(join, left, ordered) ?? { ...join, left };
    }
    if (join.kind === "right") {
      if ([...columnsIn(filter.key)].some((index) => index < width)) return null;
      const key = mapColumns(filter.key, (index) => index - width);
      const right = this.#restrict(join.right, { ...filter, key }, ordered);
      return right === null ? null : { ...join, right };
    }
    if (join.kind === "mark") {
      if (!onLeft) return null;
      const left = this.#restrict(join.left, filter, ordered);
      return left === null ? null : { ...join, left };
    }
    if (
      join.kind !== "inner" &&
      join.kind !== "semi" &&
      join.kind !== "anti" &&
      join.kind !== "cross"
    )
      return null;
    if (!onLeft && [...columnsIn(filter.key)].some((index) => index < width)) return null;
    const key = onLeft ? filter.key : mapColumns(filter.key, (index) => index - width);
    // An equality carries the filter to the other side, and there and here drops NULL keys. An
    // anti join keeps its unmatched rows, so its NULL keys stay with the side they came from.
    const pair = pairsOf(join).pairs.find(
      (candidate) =>
        !candidate.nullSafe &&
        sameExpr(onLeft ? candidate.left : candidate.right, key) &&
        samePhysicalType(candidate.left.type, candidate.right.type) &&
        keyExpr(onLeft ? candidate.right : candidate.left),
    );
    const near: KeyFilter = {
      ...filter,
      key,
      keepNull: filter.keepNull && (pair === undefined || join.kind === "anti"),
    };
    const far: KeyFilter | null =
      pair === undefined
        ? null
        : { ...filter, key: onLeft ? pair.right : pair.left, keepNull: false };
    const leftFilter = onLeft ? near : far;
    const rightFilter = onLeft ? far : near;
    const left = leftFilter === null ? null : this.#restrict(join.left, leftFilter, ordered);
    const right = rightFilter === null ? null : this.#restrict(join.right, rightFilter, ordered);
    if (left === null && right === null) return null;
    if (left !== null && right === null && join.kind === "inner") {
      const turned = this.#turnRestricted(join, left, ordered);
      if (turned !== null) return turned;
    }
    return { ...join, left: left ?? join.left, right: right ?? join.right };
  }

  /** `join` turned around over `left`, its restricted outer side, whose keys then restrict the other. */
  #turnRestricted(join: JoinRel, left: Rel, ordered: boolean): Rel | null {
    const outer: Pushed = {
      rel: left,
      map: left.output.map((_, index) => index),
      carried: [],
      ordinal: null,
      outer: null,
    };
    const turned = this.#turn(join, outer, ordered, ordered);
    if (turned === null) return null;
    return this.#take(
      turned.ordinal === null ? turned.rel : this.#sortBy(turned.rel, turned.ordinal),
      turned.map,
      join.output,
    );
  }

  // ---- Shared pieces ----

  /** `input` with each row's position as a last column. */
  #numbered(input: Rel): Rel {
    const numbered: Rel = {
      op: "window",
      id: this.#builder.id(),
      input,
      partitionBy: [],
      orderBy: [],
      functions: [{ fn: "row_number", args: [], frame: null, type: INT8 }],
      output: [...input.output, { name: mint("page position"), type: INT8, nullable: false }],
    };
    this.#positions.add(numbered);
    return numbered;
  }

  #substitute(expr: ScalarExpr, exprs: readonly ScalarExpr[]): ScalarExpr | null {
    if (expr.op === "column") return exprs[expr.index] ?? null;
    if (expr.op === "cast") {
      const input = this.#substitute(expr.input, exprs);
      return input === null ? null : { ...expr, input };
    }
    return columnsIn(expr).size === 0 ? expr : null;
  }

  #sortBy(input: Rel, ordinal: number): Rel {
    return {
      op: "sort",
      id: this.#builder.id(),
      input,
      keys: [ordinalKey(ordinal)],
      limit: null,
      offset: null,
      withTies: false,
      output: input.output,
    };
  }

  /** `rel`'s columns `map`, as `output`. */
  #take(rel: Rel, map: readonly number[], output: readonly OutputColumn[]): Rel {
    if (map.length === rel.output.length && map.every((from, index) => from === index))
      return { ...rel, output };
    return {
      op: "project",
      id: this.#builder.id(),
      input: rel,
      exprs: map.map((from) => column(from, at(rel.output, from).type)),
      hiddenTrim: true,
      output,
    };
  }
}

const NO_SLOTS: ReadonlySet<number> = new Set();

/** Whether `capBytes` has room for a copy of each of `queries` where `root` reads it. */
function fewCopies(root: Rel, queries: ReadonlyMap<number, Rel>, capBytes: number): boolean {
  const known = new Map<number, number>();
  /** The operators of the copies under `rel`; with its own, if it is in a copy itself. */
  const copied = (rel: Rel, own: 0 | 1): number => {
    const query = rel.op === "cteScan" ? queries.get(rel.slot) : undefined;
    if (rel.op === "cteScan" && query !== undefined) {
      const operators = known.get(rel.slot) ?? copied(query, 1);
      known.set(rel.slot, operators);
      return operators;
    }
    let operators: number = own;
    mapInputs(rel, (input) => {
      operators += copied(input, own);
      return input;
    });
    return operators;
  };
  return copied(root, 0) <= Math.min(MAX_COPIED_OPERATORS, capBytes / BYTES_PER_COPIED_OPERATOR);
}

const ordinalKey = (ordinal: number): SortKey => ({
  expr: column(ordinal, INT8),
  direction: "asc",
  nulls: "last",
  collation: null,
});

const keysOf = (page: PageRel): readonly SortKey[] => (page.op === "sort" ? page.keys : []);

/** A LIMIT of `times` the rows up to the end of a page, and `plus` more. */
function pageEnd(limit: Bound, offset: Bound | null, times: number, plus: number): Bound {
  return limit.kind === "const" && (offset === null || offset.kind === "const")
    ? { kind: "const", value: (limit.value + (offset?.value ?? 0)) * times + plus }
    : { kind: "end", limit, offset, times, plus };
}

/** Whether a join that `crosses` is reached through projections and filters it crosses. */
function crossesJoin(rel: Rel, crosses: Crossing): boolean {
  let current = rel;
  while (current.op === "project" || (current.op === "filter" && crosses(current)))
    current = current.input;
  return current.op === "join" && crosses(current);
}

/** The join's equality pairs, IS NOT DISTINCT FROM conjuncts of its residual included. */
function pairsOf(join: JoinRel): {
  readonly pairs: readonly KeyPair[];
  readonly rest: ScalarExpr | null;
} {
  const width = join.left.output.length;
  const pairs: KeyPair[] = join.leftKeys.map((left, index) => ({
    left,
    right: at(join.rightKeys, index),
    nullSafe: join.nullSafe[index] === true,
  }));
  if (join.kind === "mark" || join.residual === null) return { pairs, rest: join.residual };
  const rest: ScalarExpr[] = [];
  const conjuncts = join.residual.op === "and" ? join.residual.args : [join.residual];
  for (const conjunct of conjuncts) {
    if (
      conjunct.op === "distinctFrom" &&
      conjunct.negated &&
      slotKeyType(conjunct.left.type) &&
      samePhysicalType(conjunct.left.type, conjunct.right.type)
    ) {
      const sides = [conjunct.left, conjunct.right].map((expr) => [...columnsIn(expr)]);
      const isLeft = (side: readonly number[]) => side.length > 0 && side.every((i) => i < width);
      const isRight = (side: readonly number[]) => side.length > 0 && side.every((i) => i >= width);
      const [a = [], b = []] = sides;
      const shift = (expr: ScalarExpr) => mapColumns(expr, (index) => index - width);
      if (isLeft(a) && isRight(b)) {
        pairs.push({ left: conjunct.left, right: shift(conjunct.right), nullSafe: true });
        continue;
      }
      if (isRight(a) && isLeft(b)) {
        pairs.push({ left: conjunct.right, right: shift(conjunct.left), nullSafe: true });
        continue;
      }
    }
    rest.push(conjunct);
  }
  return {
    pairs,
    rest:
      rest.length === 0
        ? null
        : rest.length === 1
          ? at(rest, 0)
          : { op: "and", args: rest, type: BOOL },
  };
}

/** Output columns of `rel` that come from the joined side of a join the page crosses. */
function joinedColumns(rel: Rel, crosses: Crossing): Set<number> {
  if (rel.op === "project") {
    const inner = joinedColumns(rel.input, crosses);
    const out = new Set<number>();
    for (const [index, expr] of rel.exprs.entries())
      if ([...columnsIn(expr)].some((from) => inner.has(from))) out.add(index);
    return out;
  }
  if (rel.op === "filter" && crosses(rel)) return joinedColumns(rel.input, crosses);
  if (rel.op !== "join" || !crosses(rel)) return new Set();
  const out = joinedColumns(rel.left, crosses);
  for (let index = rel.left.output.length; index < rel.output.length; index += 1) out.add(index);
  return out;
}

/** A page of at most one row has one order. */
function oneRowPage(page: PageRel): boolean {
  return (
    page.limit?.kind === "const" && page.limit.value <= 1 && !(page.op === "sort" && page.withTies)
  );
}

function exactlyOneRow(rel: Rel): boolean {
  if (rel.op === "project") return exactlyOneRow(rel.input);
  if (rel.op === "values") return rel.rows.length === 1;
  return rel.op === "aggregate" && rel.groupBy.length === 0 && rel.groupingSets === null;
}

function oneRowAtMost(rel: Rel): boolean {
  if (exactlyOneRow(rel)) return true;
  if (rel.op === "project" || rel.op === "filter") return oneRowAtMost(rel.input);
  if (rel.op === "limit" || (rel.op === "sort" && !rel.withTies))
    return (rel.limit?.kind === "const" && rel.limit.value <= 1) || oneRowAtMost(rel.input);
  return false;
}

/**
 * Reconstructs the conditions an `indexRange` or `keyLookup` enforces (including non-nullness of
 * any nullable index columns omitted by the index), extending `read` with any indexed column that
 * was pruned away when the original access path consumed its predicate.
 */
function indexConditionsFor(
  source: Extract<Rel, { op: "indexRange" | "keyLookup" }>,
  table: TableDef,
  columnIds: readonly number[],
  read: TableRead,
): readonly ScalarExpr[] | null {
  const constrained = new Set<number>();
  const keyColumn = (indexAt: number): ScalarExpr | null => {
    const id = columnIds[indexAt];
    if (id === undefined) return null;
    const def = table.columns.find((candidate) => candidate.id === id);
    if (def === undefined) return null;
    let position = read.columns.indexOf(id);
    if (position === -1) position = read.use(def);
    return column(position, def.type);
  };
  const conditions = extractIndexConditions(source, keyColumn, (at) => constrained.add(at));
  if (conditions === null) return null;
  for (let indexAt = 0; indexAt < columnIds.length; indexAt++) {
    if (constrained.has(indexAt)) continue;
    const id = columnIds[indexAt];
    const def = table.columns.find((candidate) => candidate.id === id);
    if (def === undefined) return null;
    if (!def.nullable) continue;
    const col = keyColumn(indexAt);
    if (col === null) return null;
    conditions.push({ op: "isNull", arg: col, negated: true, type: BOOL });
  }
  return conditions;
}

/**
 * Applies the module's rewrites to a query's root, and gives the plans to try first for some of its
 * pages. `keySlots` receives the slots its joins fill. `sharedQueries` are the subqueries whose rows
 * the statement computes once, by slot.
 */
export function pageFirst(
  root: Rel,
  builder: PlanBuilder,
  initSlots: ReadonlySet<number>,
  keySlots: Set<number>,
  sharedQueries: ReadonlyMap<number, Rel>,
): { readonly root: Rel; readonly attempts: readonly Attempt[] } {
  const pages = new PageFirst(root, builder, initSlots, keySlots, sharedQueries);
  return { root: pages.rewrite(root), attempts: pages.attempts };
}
