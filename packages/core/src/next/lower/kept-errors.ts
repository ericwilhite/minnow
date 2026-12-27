/**
 * The errors of rows that a later operator drops.
 *
 * PostgreSQL computes the expressions of a subquery in FROM where their rows are used: it pulls
 * the subquery up, so `10 / x` is computed for the rows a join above it keeps. It runs a
 * correlated subquery once for each outer row, so it never sees the rows that no outer row asks
 * for. Lowering computes both below the join, for every row. Without more, a division by zero in a
 * row without a partner would fail a statement that PostgreSQL answers.
 *
 * - **Expressions that can raise move above the join** (`lift`), where only the rows it keeps
 *   are left. Only a strict one moves above the nullable side of an outer join: it is NULL for a
 *   missing row. An expression that a condition on its own table reads stays, as PostgreSQL tests
 *   that condition for each row of the table.
 * - **A correlated aggregate keeps the errors of its groups** (`keepErrors`): it has to run below
 *   the join, so an argument that raises becomes `keep_value(x)`, NULL there, and `keep_error(x)`,
 *   whose minimum the group carries. The value above the join is `raise_kept(value, error)`.
 *   Where a group has several errors, which of them is raised is open, as in PostgreSQL.
 * - **A float total that overflows** gives NULL, and its error above the join (float-totals.ts).
 *
 * PostgreSQL computes a subquery with DISTINCT, GROUP BY, LIMIT, a window or a volatile function
 * whole, below the join, and so a CTE that it does not inline. Their errors are raised here too,
 * whether or not the join keeps the row, and so are those in a condition of EXISTS, which
 * PostgreSQL joins.
 */
import { mint, NUL } from "../../engine/minted-names.js";
import { KEEP_ERROR, KEEP_VALUE, NON_STRICT_FUNCTIONS, RAISE_KEPT } from "../ir/functions.js";
import type { AggregateCall, OutputColumn, Rel, ScalarExpr, SortKey } from "../ir/ir.js";
import { operandsOf } from "../ir/operands.js";
import { isPureNonVolatileExpr } from "./aggregate-pushdown.js";
import { canRaise, isVolatile } from "./can-raise.js";
import {
  addTotal,
  anyOf,
  BOOL,
  call,
  Calls,
  isNull,
  neverNull,
  overflows,
  plainCall,
  raising,
  TEXT,
} from "./float-totals.js";
import { at, column, columnsIn, mapColumns, mapOperands, substitute } from "./plan.js";
import { boolLiteral } from "./literals.js";
import { conditionOf, conjunctsOf, identity, mapInputs } from "./tree.js";

type AggregateRel = Extract<Rel, { op: "aggregate" }>;
type JoinRel = Extract<Rel, { op: "join" }>;
type ProjectRel = Extract<Rel, { op: "project" }>;
type WindowRel = Extract<Rel, { op: "window" }>;
type FilterRel = Extract<Rel, { op: "filter" }>;

/** What stands above a relation: no join; a join; one that gives NULLs for a missing row. */
type Above = "nothing" | "join" | "outer join";

/** Where a relation stands. */
interface Place {
  readonly above: Above;
  /** It is a correlated subquery, up to its first join: PostgreSQL runs it for each outer row. */
  readonly correlated: boolean;
  /** Conditions above, over its output, that PostgreSQL tests where it reads the rows. */
  readonly tested: readonly ScalarExpr[];
}
const ALONE: Place = { above: "nothing", correlated: false, tested: [] };

/** `rel` and what the columns of the relation it stands for are over its output. */
interface Lifted {
  readonly rel: Rel;
  /** Null: its output, as it is. */
  readonly exprs: readonly ScalarExpr[] | null;
  /** Errors, over its output, of the whole row: the join raises them for the rows it meets. */
  readonly errors: readonly ScalarExpr[];
}

/** Whether `expr` reads a column and is NULL where any column it reads is. */
const isStrict = (expr: ScalarExpr): boolean => columnsIn(expr).size > 0 && callsStrict(expr);

/** Whether `expr` is made of nothing but functions that are NULL for any NULL. */
function callsStrict(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return true;
    case "call":
      return expr.fn === RAISE_KEPT
        ? callsStrict(at(expr.args, 0))
        : !NON_STRICT_FUNCTIONS.has(expr.fn) && expr.args.every(callsStrict);
    case "inList":
      return callsStrict(expr.arg) && expr.list.every(({ op }) => op === "literal");
    case "cast":
    case "compare":
    case "like":
    case "not":
      return operandsOf(expr).every(callsStrict);
    default:
      return false;
  }
}

/** Whether `expr` raises the kept error of a group. */
const raisesKept = (expr: ScalarExpr): boolean =>
  (expr.op === "call" && expr.fn === RAISE_KEPT) || operandsOf(expr).some(raisesKept);

/** Aggregates that the executor runs only by themselves, without a kept error beside them. */
const ORDERED_SET: ReadonlySet<string> = new Set(["percentile_cont", "percentile_disc", "mode"]);

const minted = (name: string, kind: RegExp): boolean =>
  name.startsWith(NUL) && kind.test(name.slice(1));

/** Whether `rel` is what is left of EXISTS: the keys that have a row. PostgreSQL joins it too. */
const isExists = ({ output }: Rel): boolean =>
  output.every(({ name }) => minted(name, /^correlation (?:key|match) ?/u));

/**
 * Whether PostgreSQL runs the subquery `rel` for each outer row: decorrelation joins it by a key.
 * It joins the rows of a simple LATERAL subquery in place, which has the columns as written.
 */
const isCorrelated = (rel: ProjectRel, volatile: boolean): boolean =>
  rel.output.some(({ name }) => minted(name, /^(?:correlation|lateral(?: row)?) key /u)) &&
  !isExists(rel) &&
  (volatile || !joinedInPlace(rel.input) || rel.output.every(({ name }) => name.startsWith(NUL)));

/** Whether `rel` is EXISTS in a correlated subquery, by `keys` of `other` that read the outer row. */
const isInnerExists = (rel: Rel, keys: readonly ScalarExpr[], other: Rel): boolean =>
  isExists(rel) &&
  keys.some((key) =>
    [...columnsIn(key)].some((index) =>
      minted(at(other.output, index).name, /^correlation probe /u),
    ),
  );
const isRankName = (name: string): boolean => name.startsWith(`${NUL}lateral row `);

const keepValue = (x: ScalarExpr) => call(KEEP_VALUE, x.type, x);
const keepError = (x: ScalarExpr) => call(KEEP_ERROR, TEXT, x);

class Lifting {
  constructor(
    readonly nextId: () => number,
    readonly initSlots: ReadonlySet<number>,
    /** Relations, by id, that PostgreSQL computes whole for a reason their shape does not tell. */
    readonly whole: ReadonlySet<number>,
  ) {}

  /** Whether `expr` raises for some rows and may be computed elsewhere, or not at all. */
  #raises(expr: ScalarExpr): boolean {
    return canRaise(expr) && !isVolatile(expr) && columnsIn(expr).size > 0;
  }

  /** Whether an outer join gives NULL for `expr` where PostgreSQL computes it above the join. */
  #strict(expr: ScalarExpr): boolean {
    return isStrict(expr) && isPureNonVolatileExpr(expr, this.initSlots);
  }

  /** `rel` with the output it had. */
  settled(rel: Rel): Rel {
    const { rel: next, exprs } = this.lift(rel, ALONE);
    return exprs === null ? next : this.#project(next, exprs, rel.output);
  }

  #alone(rel: Rel): Lifted {
    return { rel: this.settled(rel), exprs: null, errors: [] };
  }

  #project(input: Rel, exprs: readonly ScalarExpr[], output: readonly OutputColumn[]): ProjectRel {
    const id = this.nextId();
    return input.op === "project"
      ? {
          op: "project",
          id,
          input: input.input,
          exprs: exprs.map((expr) => substitute(expr, input.exprs)),
          output,
        }
      : { op: "project", id, input, exprs, output };
  }

  lift(rel: Rel, place: Place): Lifted {
    if (place.above !== "nothing" && this.whole.has(rel.id)) return this.#alone(rel);
    switch (rel.op) {
      case "project":
        return this.#liftProject(rel, place);
      case "filter":
        return this.#liftFilter(rel, place);
      case "join":
        return this.#liftJoin(rel, place);
      case "window":
        if (place.correlated && isRankName(at(rel.output, rel.output.length - 1).name))
          return this.#liftRank(rel, place);
        break;
      case "aggregate":
        if (place.correlated) return this.#keepErrors(rel);
        break;
    }
    return {
      rel: mapInputs(rel, (input) => this.settled(input)),
      exprs: null,
      errors: [],
    };
  }

  #liftProject(rel: ProjectRel, place: Place): Lifted {
    const { above } = place;
    const volatile = rel.exprs.some(isVolatile);
    const correlated = place.correlated || (above !== "nothing" && isCorrelated(rel, volatile));
    if (above !== "nothing" && !correlated && volatile) return this.#alone(rel);
    const tested = correlated ? [] : place.tested;
    const input = this.lift(rel.input, {
      above,
      correlated,
      tested: tested.map((expr) => substitute(expr, rel.exprs)),
    });
    const over = input.exprs;
    const exprs = over === null ? rel.exprs : rel.exprs.map((expr) => substitute(expr, over));
    const own = (): Lifted => ({
      rel: input.rel === rel.input && over === null ? rel : { ...rel, input: input.rel, exprs },
      exprs: null,
      errors: [],
    });
    if (above === "nothing" || (over === null && !joinedInPlace(rel.input))) return own();
    if (input.errors.length === 0 && !exprs.some((expr) => this.#raises(expr))) return own();

    // The columns that stay, those that the moved expressions read, and the kept pairs.
    const below: ScalarExpr[] = [];
    const output: OutputColumn[] = [];
    const columnOf = new Map<string, number>();
    const stay = (expr: ScalarExpr, like: OutputColumn): ScalarExpr => {
      const key = identity(expr);
      let index = columnOf.get(key);
      if (index === undefined) {
        index = below.length;
        below.push(expr);
        output.push(like);
        columnOf.set(key, index);
      }
      return column(index, expr.type);
    };
    const kept = (expr: ScalarExpr): OutputColumn => ({
      name: mint("argument", below.length),
      type: expr.type,
      nullable: true,
    });
    const raised = (expr: ScalarExpr): ScalarExpr =>
      mapColumns(expr, (from) => {
        const like = at(input.rel.output, from);
        return columnIndex(stay(column(from, like.type), like));
      });
    const inPlace = new Set(tested.flatMap((expr) => [...columnsIn(expr)]));
    const moved = exprs.map((expr, index): ScalarExpr => {
      if (inPlace.has(index) || !this.#raises(expr)) return stay(expr, at(rel.output, index));
      if (above === "join" || this.#strict(expr)) return raised(expr);
      // PostgreSQL computes such an expression below an outer join too, for each row there.
      if (!correlated) return stay(expr, at(rel.output, index));
      const value = keepValue(expr);
      const error = keepError(expr);
      return raising(stay(value, kept(value)), [stay(error, kept(error))]);
    });
    return {
      rel: { ...rel, input: input.rel, exprs: below, output },
      exprs: moved,
      errors: input.errors.map(raised),
    };
  }

  #liftFilter(rel: FilterRel, place: Place): Lifted {
    const own = conjunctsOf(rel.predicate).map(conditionOf);
    const tested = place.correlated ? [] : [...place.tested, ...own];
    const input = this.lift(rel.input, { ...place, tested });
    if (input.exprs === null)
      return {
        rel: input.rel === rel.input ? rel : { ...rel, input: input.rel },
        exprs: null,
        errors: [],
      };
    const predicate = substitute(rel.predicate, input.exprs);
    const { output } = input.rel;
    if (!place.correlated || !raisesKept(predicate))
      return {
        rel: {
          ...rel,
          input: input.rel,
          // The rows that raise have the first ranks: a bound from above keeps one of them, and
          // stays the plain bound by which the executor ranks only that many rows.
          predicate: (upToRank(rel) ? [] : input.errors).reduce<ScalarExpr>(
            (kept, error) => ({ op: "or", args: [kept, isNull(error, true)], type: BOOL }),
            predicate,
          ),
          output,
        },
        exprs: input.exprs,
        errors: input.errors,
      };
    const width = output.length;
    const project: ProjectRel = {
      op: "project",
      id: this.nextId(),
      input: input.rel,
      exprs: identityOf(input.rel),
      output,
    };
    return {
      rel: this.#tested(project, raising(predicate, input.errors)),
      exprs: input.exprs,
      errors: [column(width + 1, TEXT)],
    };
  }

  #liftJoin(rel: JoinRel, { above, tested }: Place): Lifted {
    const oneSided = rel.kind === "semi" || rel.kind === "anti" || rel.kind === "mark";
    const under = above === "nothing" ? "join" : above;
    const leftAbove = rel.kind === "right" || rel.kind === "full" ? "outer join" : under;
    const rightAbove = rel.kind === "left" || rel.kind === "full" ? "outer join" : under;
    // A join without keys computes its condition for all pairs, so for every row that has any.
    const read = new Set<number>();
    for (const condition of [rel.residual, rel.filter ?? null])
      if (condition !== null && rel.leftKeys.length === 0) columnsIn(condition, read);
    const width = rel.left.output.length;
    // A strict condition on the nullable side of an outer join makes PostgreSQL join the rows
    // without NULLs for the missing ones, and so test it below.
    const testedOf = (side: Above, from: number, to: number): readonly ScalarExpr[] =>
      tested
        .filter(
          (expr) =>
            [...columnsIn(expr)].every((index) => index >= from && index < to) &&
            (side === "join" || this.#strict(expr)),
        )
        .map((expr) => mapColumns(expr, (index) => index - from));
    const left = this.#pinned(
      this.lift(rel.left, {
        above: leftAbove,
        correlated: isInnerExists(rel.left, rel.rightKeys, rel.right),
        tested: testedOf(leftAbove, 0, width),
      }),
      rel.left,
      rel.leftKeys,
      [...read],
    );
    const right = oneSided
      ? { rel: this.settled(rel.right), exprs: null, errors: [] }
      : this.#pinned(
          this.lift(rel.right, {
            above: rightAbove,
            correlated: isInnerExists(rel.right, rel.leftKeys, rel.left),
            tested: testedOf(rightAbove, width, width + rel.right.output.length),
          }),
          rel.right,
          rel.rightKeys,
          [...read].map((index) => index - width),
        );
    if (left.exprs === null && right.exprs === null)
      return {
        rel:
          left.rel === rel.left && right.rel === rel.right
            ? rel
            : { ...rel, left: left.rel, right: right.rel },
        exprs: null,
        errors: [],
      };
    const shift = left.rel.output.length;
    const leftExprs = left.exprs ?? identityOf(left.rel);
    const shifted = right.rel.output.map(({ type }, index) => column(shift + index, type));
    const rightExprs = (right.exprs ?? identityOf(right.rel)).map((expr) =>
      substitute(expr, shifted),
    );
    const condition = (expr: ScalarExpr | null) =>
      expr === null ? null : substitute(expr, [...leftExprs, ...rightExprs]);
    // The join raises the errors of a row for each pair that meets its keys. The rows of a side
    // that stay without a partner raise theirs above it.
    const leftStays = oneSided || rel.kind === "left" || rel.kind === "full";
    const rightStays = rel.kind === "right" || rel.kind === "full";
    const rightErrors = right.errors.map((error) => substitute(error, shifted));
    const met = [...(leftStays ? [] : left.errors), ...(rightStays ? [] : rightErrors)];
    const later = [...(leftStays ? left.errors : []), ...(rightStays ? rightErrors : [])];
    const residual = condition(rel.residual);
    const outer = (side: Rel, nullable: boolean) =>
      nullable ? side.output.map((like) => ({ ...like, nullable: true })) : side.output;
    const joined = [
      ...outer(left.rel, rel.kind === "right" || rel.kind === "full"),
      ...(oneSided ? [] : outer(right.rel, rel.kind === "left" || rel.kind === "full")),
    ];
    const mark = rel.kind === "mark" ? at(rel.output, rel.output.length - 1) : null;
    const next: JoinRel = {
      ...rel,
      left: left.rel,
      right: right.rel,
      leftKeys: rel.leftKeys.map((key) => substitute(key, leftExprs)),
      rightKeys: rel.rightKeys.map((key) => substitute(key, right.exprs ?? identityOf(right.rel))),
      residual: met.length === 0 ? residual : raising(residual ?? boolLiteral(true), met),
      ...(rel.filter === undefined ? {} : { filter: condition(rel.filter) }),
      output: mark === null ? joined : [...joined, mark],
    };
    const last = above === "nothing" && later.length > 0;
    return {
      rel: last
        ? {
            op: "filter",
            id: this.nextId(),
            input: next,
            predicate: raising(boolLiteral(true), later),
            output: next.output,
          }
        : next,
      exprs: [
        ...leftExprs,
        ...(oneSided ? [] : rightExprs),
        ...(mark === null ? [] : [column(joined.length, mark.type)]),
      ],
      errors: last ? [] : later,
    };
  }

  /**
   * `side` of a join with the columns that `keys` read, and those at `also`, in its output: the
   * join computes them for every row of the side.
   */
  #pinned(side: Lifted, before: Rel, keys: readonly ScalarExpr[], also: readonly number[]): Lifted {
    const { exprs } = side;
    if (exprs === null) return side;
    const read = new Set(also);
    for (const key of keys) columnsIn(key, read);
    const pins = [...read].filter((index) => {
      const expr = exprs[index];
      return expr !== undefined && expr.op !== "column";
    });
    if (pins.length === 0) return side;
    const width = side.rel.output.length;
    return {
      rel: this.#project(
        side.rel,
        [...identityOf(side.rel), ...pins.map((index) => at(exprs, index))],
        [...side.rel.output, ...pins.map((index) => at(before.output, index))],
      ),
      exprs: exprs.map((expr, index) => {
        const pin = pins.indexOf(index);
        return pin < 0 ? expr : column(width + pin, expr.type);
      }),
      errors: side.errors,
    };
  }

  /**
   * The rank of a LATERAL subquery's rows for each outer row, by which its LIMIT counts them. The
   * rows whose condition or order raises come first, so the outer row meets the error.
   */
  #liftRank(rel: WindowRel, place: Place): Lifted {
    const input = this.#pinned(
      this.lift(rel.input, place),
      rel.input,
      rel.functions.flatMap((next) => next.args),
      rel.partitionBy,
    );
    const exprs = input.exprs ?? identityOf(input.rel);
    let rows = input.rel;
    let errors = [...input.errors];
    if (rows.op === "project") {
      const { rows: read, condition } = this.#withoutRaising(rows.input);
      if (condition !== null) {
        errors.push(column(rows.output.length + 1, TEXT));
        rows = this.#tested({ ...rows, input: read }, condition);
      }
    }
    const added: ScalarExpr[] = [];
    const add = (expr: ScalarExpr): ScalarExpr =>
      column(rows.output.length + added.push(expr) - 1, expr.type);
    const order = rel.orderBy.map((key) => ({ ...key, expr: substitute(key.expr, exprs) }));
    const raising = order.filter(({ expr }) => this.#raises(expr));
    // NULL in a first key that is never NULL is its error: it puts the row first by itself.
    const [lead] = order;
    const alone =
      errors.length === 0 &&
      raising.length === 1 &&
      lead !== undefined &&
      raising[0] === lead &&
      neverNull(lead.expr, rows);
    const orderBy = order.map((key): SortKey => {
      const { expr } = key;
      if (expr.op === "column") return { ...key, expr };
      if (!raising.includes(key)) return { ...key, expr: add(expr) };
      const value = add(keepValue(expr));
      const failed: ScalarExpr = {
        op: "case",
        branches: [{ when: isNull(value), then: expr }],
        otherwise: null,
        type: expr.type,
      };
      errors.push(keepError(alone ? failed : expr));
      return { ...key, expr: value, ...(alone ? { nulls: "first" } : {}) };
    });
    if (errors.length === 0 && added.length === 0 && input.exprs === null)
      return {
        rel: rows === rel.input ? rel : { ...rel, input: rows },
        exprs: null,
        errors: [],
      };
    if (errors.length > 0 && !alone) {
      const error = add(anyOf(errors));
      errors = [error];
      orderBy.unshift({ expr: error, direction: "asc", nulls: "last", collation: null });
    }
    if (added.length > 0)
      rows = this.#project(
        rows,
        [...identityOf(rows), ...added],
        [
          ...rows.output,
          ...added.map(({ type }, index) => ({
            name: mint("argument", rows.output.length + index),
            type,
            nullable: true,
          })),
        ],
      );
    const width = rows.output.length;
    const ranks = rel.output.slice(rel.input.output.length);
    const output = [...rows.output, ...ranks];
    const functions = rel.functions.map((next) => ({
      ...next,
      args: next.args.map((arg) => substitute(arg, exprs)),
    }));
    return {
      rel: {
        ...rel,
        input: rows,
        partitionBy: rel.partitionBy.map((index) => columnIndex(at(exprs, index))),
        orderBy,
        functions,
        output,
      },
      exprs: [...exprs, ...ranks.map(({ type }, index) => column(width + index, type))],
      errors,
    };
  }

  /** The groups of a correlated aggregate: those that no outer row asks for raise nothing. */
  #keepErrors(agg: AggregateRel): Lifted {
    const below = this.settled(agg.input);
    const plain = {
      rel: below === agg.input ? agg : { ...agg, input: below },
      exprs: null,
      errors: [],
    };
    // `sum(x ORDER BY y)` reads its rows sorted.
    const sort = below.op === "sort" && below.limit === null ? below : null;
    const input = sort === null ? below : sort.input;
    if (
      agg.groupingSets !== null ||
      input.op !== "project" ||
      agg.aggregates.some(({ fn }) => ORDERED_SET.has(fn))
    )
      return plain;
    const { rows, condition } = this.#withoutRaising(input.input);
    const raise = input.exprs.some((expr) => this.#raises(expr)) || condition !== null;
    if (!raise && !agg.aggregates.some(overflows)) return plain;

    const exprs = [...input.exprs];
    const output = [...input.output];
    const append = (expr: ScalarExpr): ScalarExpr => {
      output.push({ name: mint("argument", exprs.length), type: expr.type, nullable: true });
      return column(exprs.push(expr) - 1, expr.type);
    };
    const errorAt = new Map<number, ScalarExpr>();
    for (const [index, expr] of input.exprs.entries()) {
      if (!this.#raises(expr)) continue;
      exprs[index] = keepValue(expr);
      errorAt.set(index, append(keepError(expr)));
    }
    const errorsOf = (read: readonly ScalarExpr[]): ScalarExpr[] => [
      ...new Set(
        read
          .flatMap((expr) => [...columnsIn(expr)])
          .map((index) => errorAt.get(index))
          .filter((error) => error !== undefined),
      ),
    ];

    // A key that is never NULL tells a group from the NULLs an outer join gives without one.
    const calls = new Calls(agg);
    const key = agg.groupBy.findIndex((index) => neverNull(at(input.exprs, index), input.input));
    const present = key < 0 ? null : [isNull(column(key, at(agg.output, key).type), true)];
    const least = (error: ScalarExpr, filter: ScalarExpr | null) =>
      calls.added(plainCall("min", error, TEXT, filter));
    const values = agg.aggregates.map((next, index) => {
      const like = at(agg.output, agg.groupBy.length + index);
      const read = errorsOf([...next.args, ...next.orderBy.map((key) => key.expr)]);
      const kept: AggregateCall =
        read.length > 0 && next.fn.endsWith("_object_agg")
          ? // A key that raises is not the NULL key these refuse.
            { ...next, filter: append(unraised(next.filter, read, exprs)) }
          : next;
      const { value, overflow } = overflows(kept)
        ? addTotal(calls, kept, like, present)
        : { value: calls.added(kept, like), overflow: null };
      return raising(value, [
        ...errorsOf(next.filter === null ? [] : [next.filter]).map((error) => least(error, null)),
        ...read.map((error) => least(error, next.filter)),
        ...(overflow === null ? [] : [overflow]),
      ]);
    });
    const groupErrors = errorsOf([
      ...agg.groupBy.map((index) => column(index, at(input.output, index).type)),
      ...(sort === null ? [] : sort.keys.map((key) => key.expr)),
    ]);
    const project: ProjectRel = { ...input, input: rows, exprs, output };
    if (condition !== null) groupErrors.push(column(exprs.length + 1, TEXT));
    const source = condition === null ? project : this.#tested(project, condition);
    const errors = groupErrors.map((error) => least(error, null));
    return {
      rel: calls.over(sort === null ? source : { ...sort, input: source, output: source.output }),
      exprs: [
        ...agg.groupBy.map((_, index) => column(index, at(agg.output, index).type)),
        ...values,
      ],
      errors,
    };
  }

  /**
   * The rows of `project` that meet `condition`, over its input, and those for which it raises;
   * with the two columns `keep_value` and `keep_error` of it after the others.
   */
  #tested(project: ProjectRel, condition: ScalarExpr): FilterRel {
    const width = project.output.length;
    const exprs = [...project.exprs, keepValue(condition), keepError(condition)];
    const output = [
      ...project.output,
      { name: mint("argument", width), type: BOOL, nullable: true },
      { name: mint("argument", width + 1), type: TEXT, nullable: true },
    ];
    return {
      op: "filter",
      id: this.nextId(),
      input: { ...project, exprs, output },
      predicate: {
        op: "or",
        args: [column(width, BOOL), isNull(column(width + 1, TEXT), true)],
        type: BOOL,
      },
      output,
    };
  }

  /** `rel` without the part of its condition that raises, and that part. */
  #withoutRaising(rel: Rel): { readonly rows: Rel; readonly condition: ScalarExpr | null } {
    const written = rel.op === "scan" ? rel.filter : rel.op === "filter" ? rel.predicate : null;
    const conjuncts = conjunctsOf(written);
    const raising = conjuncts.filter((conjunct) => this.#raises(conjunct));
    if (raising.length === 0) return { rows: rel, condition: null };
    const typed = (list: readonly ScalarExpr[]) =>
      list.length <= 1 ? (list[0] ?? null) : ({ op: "and", args: list, type: BOOL } as const);
    const rest = typed(conjuncts.filter((conjunct) => !raising.includes(conjunct)));
    const condition = typed(raising);
    if (rel.op === "scan") return { rows: { ...rel, filter: rest }, condition };
    if (rel.op === "filter")
      return { rows: rest === null ? rel.input : { ...rel, predicate: rest }, condition };
    return { rows: rel, condition: null };
  }
}

/** Whether `rel` keeps the rows of each rank up to a number. */
const upToRank = ({ input, predicate }: FilterRel): boolean =>
  predicate.op === "compare" &&
  predicate.cmp === "<=" &&
  predicate.left.op === "column" &&
  isRankName(at(input.output, predicate.left.index).name);

/** Whether PostgreSQL joins the rows of `rel` in place, and does not compute it as a whole. */
function joinedInPlace(rel: Rel): boolean {
  switch (rel.op) {
    case "aggregate":
    case "distinct":
    case "limit":
    case "sort":
    case "setOp":
    case "window":
    case "recursive":
      return false;
    case "project":
    case "filter":
      return joinedInPlace(rel.input);
    default:
      return true;
  }
}

const identityOf = (rel: Rel): readonly ScalarExpr[] =>
  rel.output.map(({ type }, index) => column(index, type));

const columnIndex = (expr: ScalarExpr): number => {
  if (expr.op !== "column") throw new TypeError("A partition key is a column");
  return expr.index;
};

/** `filter`, and none of `errors`: columns of a project, whose expressions are `exprs`. */
const unraised = (
  filter: ScalarExpr | null,
  errors: readonly ScalarExpr[],
  exprs: readonly ScalarExpr[],
): ScalarExpr => ({
  op: "and",
  type: BOOL,
  args: [...(filter === null ? [] : [filter]), ...errors.map((error) => isNull(error))].map(
    (expr) => substitute(expr, exprs),
  ),
});

/** `expr` as if no group kept an error. */
export const withoutKept = (expr: ScalarExpr): ScalarExpr =>
  expr.op === "call" && expr.fn === RAISE_KEPT
    ? withoutKept(at(expr.args, 0))
    : mapOperands(expr, withoutKept);

/** `root`, which raises no error of a row that a join drops. */
export function keepDroppedErrors(
  root: Rel,
  nextId: () => number,
  initSlots: ReadonlySet<number>,
  whole: ReadonlySet<number>,
): Rel {
  return new Lifting(nextId, initSlots, whole).settled(root);
}
