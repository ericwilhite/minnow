/**
 * Page first: work proportional to the page a query returns.
 *
 * `SELECT g.id, (SELECT count(*) FROM t WHERE t.grp = g.id) FROM g ORDER BY g.name LIMIT 50`
 * lowers to `limit(g LEFT JOIN (t grouped by grp))`: every group is built and every parent
 * joined, then 50 rows are kept. Two rewrites over the typed IR make it read what 50 rows need.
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
 * `jsonArrayFrom`).
 *
 * A right join emits in `R`'s order, so the page rows carry their position (`row_number`) and one
 * sort by it above the joins restores the order the statement had.
 *
 * ## What is never rewritten
 * Volatile plans, writes, init plans, recursive steps: how often and in which order they evaluate
 * is observable, or their slots belong to another program.
 */
import { mint } from "../../engine/minted-names.js";
import type { TableDef } from "../access/catalog.js";
import type { AggregateCall, OutputColumn, Rel, ScalarExpr, SortKey } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { accessPath } from "./access-path.js";
import { atMostOneMatch, isNonThrowingPureExpr } from "./aggregate-pushdown.js";
import type { Typed } from "./coerce.js";
import { at, column, columnsIn, mapColumns, TableRead, type PlanBuilder } from "./plan.js";

type JoinRel = Extract<Rel, { op: "join" }>;
type PageRel = Extract<Rel, { op: "limit" | "sort" }>;

const BOOL: PhysicalType = { kind: "bool" };
const INT8: PhysicalType = { kind: "int64" };

/**
 * A constant LIMIT above this is not a page: its joins keep their build side. A parameter's value
 * is not known here; the join decides at run time whether its keys are few enough to filter by.
 */
const PAGE_MAX_ROWS = 4096;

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

const EQUALS: ScalarExpr = {
  op: "literal",
  type: { kind: "text" },
  value: {
    form: "flat",
    type: { kind: "text" },
    length: 1,
    validity: null,
    data: {
      layout: "varlen",
      bytes: new Uint8Array([0x3d]),
      offsets: new Int32Array([0, 1]),
    },
  },
};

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
}

class PageFirst {
  readonly #builder: PlanBuilder;
  readonly #initSlots: ReadonlySet<number>;
  readonly #keySlots: Set<number>;
  constructor(builder: PlanBuilder, initSlots: ReadonlySet<number>, keySlots: Set<number>) {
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
    if (page.limit === null || !this.#crossesJoin(page.input)) return null;
    if (page.limit.kind === "const" && page.limit.value === 0) return null;
    const keys = page.op === "sort" ? page.keys : [];
    const pushed = this.#push(
      page.input,
      page,
      keys.map((key) => key.expr),
    );
    if (pushed === null) return null;
    let rel = pushed.rel;
    if (pushed.ordinal !== null) rel = this.#sortBy(rel, pushed.ordinal);
    return this.#take(rel, pushed.map, page.output);
  }

  /** Whether a join that keeps its outer side is reached through projections. */
  #crossesJoin(rel: Rel): boolean {
    let current = rel;
    while (current.op === "project") current = current.input;
    return current.op === "join" && this.#keepsLeft(current);
  }

  #keepsLeft(join: JoinRel): boolean {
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
  }

  /**
   * `page` applied as deep in `rel` as it may go. `carry` are expressions over `rel`'s output the
   * page needs below (its sort keys, then what must be computed under the OFFSET). Null when one
   * of them reads a joined column.
   */
  #push(rel: Rel, page: PageRel, carry: readonly ScalarExpr[]): Pushed | null {
    if (rel.op === "project") {
      const joined = joinedColumns(rel.input, (join) => this.#keepsLeft(join));
      const outer = (expr: ScalarExpr) => ![...columnsIn(expr)].some((index) => joined.has(index));
      const below = carry.map((expr) => this.#substitute(expr, rel.exprs));
      if (below.some((expr) => expr === null || !outer(expr))) return null;
      const early: number[] = [];
      if (page.offset !== null || page.op === "sort")
        for (const [index, expr] of rel.exprs.entries())
          if (outer(expr) && !isNonThrowingPureExpr(expr, NO_SLOTS)) early.push(index);
      const pushed = this.#push(rel.input, page, [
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
      };
    }
    if (rel.op === "join" && this.#keepsLeft(rel)) {
      const width = rel.left.output.length;
      if (carry.some((expr) => [...columnsIn(expr)].some((index) => index >= width))) return null;
      const pushed = this.#push(rel.left, page, carry);
      if (pushed === null) return null;
      const small = page.limit?.kind === "param" || (page.limit?.value ?? 0) <= PAGE_MAX_ROWS;
      const turned =
        small && rel.kind === "left" ? this.#turn(rel, pushed, !oneRowPage(page), false) : null;
      return turned ?? this.#rejoin(rel, pushed);
    }
    return this.#base(rel, page, carry);
  }

  /** The page itself: `page` over `rel`, with the carried expressions beside `rel`'s columns. */
  #base(rel: Rel, page: PageRel, carry: readonly ScalarExpr[]): Pushed {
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
    // is restored above it. Without an ORDER BY no order is owed.
    const numbered = page.op === "sort" && !oneRowPage(page);
    return {
      rel: numbered ? this.#numbered(limited) : limited,
      map: rel.output.map((_, index) => index),
      carried,
      ordinal: numbered ? limited.output.length : null,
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
    };
  }

  // ---- 2. The page's keys in the inner side ----

  /**
   * `page LEFT JOIN right` as `right RIGHT JOIN page` with the page's keys filtering `right`; null
   * when no key reaches a scan. `ordered`: the consumer sees the page's row order; `orderedRight`:
   * and the order of several matches of one page row.
   */
  #turn(join: JoinRel, page: Pushed, ordered: boolean, orderedRight: boolean): Pushed | null {
    const { pairs, rest } = pairsOf(join);
    const left = (index: number): number => at(page.map, index);
    let right = join.right;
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
        kind: "right",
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
        if (![...reads].every((index) => rel.partitionBy.includes(index))) return null;
        return { ...rel, input: this.#within(rel.input, filter, true) };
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
    return (
      this.#restrict(rel, filter, ordered) ?? {
        op: "filter",
        id: this.#builder.id(),
        input: rel,
        predicate: predicateOf(filter),
        output: rel.output,
      }
    );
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

  #restrictJoin(join: JoinRel, filter: KeyFilter, ordered: boolean): Rel | null {
    const width = join.left.output.length;
    const onLeft = [...columnsIn(filter.key)].every((index) => index < width);
    if (join.kind === "left") {
      if (!onLeft) return null;
      const left = this.#restrict(join.left, filter, ordered);
      if (left === null) return null;
      const outer: Pushed = {
        rel: left,
        map: left.output.map((_, index) => index),
        carried: [],
        ordinal: null,
      };
      const turned = this.#turn(join, outer, ordered, ordered);
      if (turned === null) return { ...join, left };
      return this.#take(
        turned.ordinal === null ? turned.rel : this.#sortBy(turned.rel, turned.ordinal),
        turned.map,
        join.output,
      );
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
    return { ...join, left: left ?? join.left, right: right ?? join.right };
  }

  // ---- Shared pieces ----

  /** `input` with each row's position as a last column. */
  #numbered(input: Rel): Rel {
    return {
      op: "window",
      id: this.#builder.id(),
      input,
      partitionBy: [],
      orderBy: [],
      functions: [{ fn: "row_number", args: [], frame: null, type: INT8 }],
      output: [...input.output, { name: mint("page position"), type: INT8, nullable: false }],
    };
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
      keys: [{ expr: column(ordinal, INT8), direction: "asc", nulls: "last", collation: null }],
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
function joinedColumns(rel: Rel, crosses: (join: JoinRel) => boolean): Set<number> {
  if (rel.op === "project") {
    const inner = joinedColumns(rel.input, crosses);
    const out = new Set<number>();
    for (const [index, expr] of rel.exprs.entries())
      if ([...columnsIn(expr)].some((from) => inner.has(from))) out.add(index);
    return out;
  }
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

/** Applies the module's rewrites to a query's root. `keySlots` receives the slots its joins fill. */
export function pageFirst(
  root: Rel,
  builder: PlanBuilder,
  initSlots: ReadonlySet<number>,
  keySlots: Set<number>,
): Rel {
  return new PageFirst(builder, initSlots, keySlots).rewrite(root);
}
