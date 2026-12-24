/**
 * What EXISTS reads of an uncorrelated subquery (`rowsForExists`), and two ways to test a value against the rows of an uncorrelated subquery, beside the mark join over
 * one column that a FROM clause attaches itself (lower/from.ts):
 *
 * - **A row test** (`(a, b) IN (query)`, `(a, b) < ANY (query)`) is a mark join (ir.ts, R20.5).
 *   `= ANY` hashes every field; PostgreSQL compares the others field by field from the left, so
 *   they are the join's residual. `x op ALL (query)` is NOT (`x negated-op ANY (query)`), which
 *   has the same NULL rules.
 * - **An array test** serves the places no join can be attached to (an outer join's ON, INSERT's
 *   VALUES): the subquery runs once as an init plan that collects its values, and the test is
 *   PostgreSQL's own `x op ANY (array)`, which hashes them for `=`.
 */
import { isMinted } from "../../engine/minted-names.js";
import type { CompiledQuery } from "../../plan/model.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
import { aggregateResult } from "../ir/functions.js";
import { byteCollation } from "../ir/join-either.js";
import type { PhysicalType } from "../types.js";
import { baseType, coerce, comparisonType, type Typed } from "./coerce.js";
import { collationOf, columnCollation, type Collated } from "./collation.js";
import { PlanningError, unsupported } from "./errors.js";
import { boolLiteral, textLiteral } from "./literals.js";
import {
  column,
  mapColumns,
  outputColumns,
  type LoweredRel,
  type PlanBuilder,
  type RelColumn,
} from "./plan.js";

type Operator = "=" | "<>" | "<" | "<=" | ">" | ">=";
type Quantifier = "any" | "all";
type Collation = ReturnType<typeof collationOf>;

const BOOL: PhysicalType = { kind: "bool" };
const NEGATED: Readonly<Record<Operator, Operator>> = {
  "=": "<>",
  "<>": "=",
  "<": ">=",
  "<=": ">",
  ">": "<=",
  ">=": "<",
};

interface Field {
  readonly test: ScalarExpr;
  readonly value: ScalarExpr;
  readonly collation: Collation;
}

/** `tests op ANY|ALL (inner)` over the rows of a clause: the join to attach, and its reading. */
export interface RowTest {
  /** Whether the test is FALSE where the mark is TRUE. */
  readonly negated: boolean;
  join(
    acc: { readonly rel: Rel; readonly columns: readonly RelColumn[] },
    position: (index: number) => number,
    mark: RelColumn,
  ): Rel;
}

export function rowTest(
  request: {
    readonly tests: readonly Collated[];
    readonly cmp: Operator;
    readonly quantifier: Quantifier;
    readonly named?: "=";
  },
  inner: LoweredRel,
  builder: PlanBuilder,
): RowTest {
  const { tests, quantifier } = request;
  if (inner.columns.length !== tests.length)
    throw new PlanningError(
      `subquery has too ${inner.columns.length < tests.length ? "few" : "many"} columns`,
      "42601",
    );
  const fields = tests.map((test, index): Field => {
    const value = innerValue(inner, index);
    const type = baseType(
      comparisonType([test, value], builder.parameters, request.named ?? request.cmp),
    );
    return {
      test: coerce(test, type, "implicit", builder.parameters).expr,
      value: coerce(value, type, "implicit", builder.parameters).expr,
      collation: collationOf([test, value], "string comparison"),
    };
  });
  const cmp = quantifier === "all" ? NEGATED[request.cmp] : request.cmp;
  const hashed = cmp === "=" ? fields.filter(({ collation }) => byteCollation(collation)) : [];
  const compared = cmp === "=" ? fields.filter((field) => !hashed.includes(field)) : fields;
  return {
    negated: quantifier === "all",
    join: (acc, position, mark) => {
      const left = (field: Field) => mapColumns(field.test, position);
      const right = (field: Field) =>
        mapColumns(field.value, (index) => acc.columns.length + index);
      const pairs = compared.map((field) => ({
        left: left(field),
        right: right(field),
        collation: field.collation,
      }));
      return {
        op: "join",
        id: builder.id(),
        kind: "mark",
        algorithm: "hash",
        left: acc.rel,
        right: inner.rel,
        leftKeys: hashed.length === 0 ? [boolLiteral(true)] : hashed.map(left),
        rightKeys: hashed.length === 0 ? [boolLiteral(true)] : hashed.map(({ value }) => value),
        nullSafe: hashed.length === 0 ? [false] : hashed.map(() => false),
        correlated: 0,
        filter: null,
        residual: pairs.length === 0 ? null : compareRows(cmp, pairs),
        publishes: [],
        output: [...outputColumns(acc.columns), ...outputColumns([mark])],
      };
    },
  };
}

function innerValue(inner: LoweredRel, index: number): Collated {
  const found = inner.columns[index];
  if (found === undefined) throw new PlanningError("subquery column vanished", "XX000");
  return {
    expr: column(index, found.type),
    nullable: found.nullable,
    big: found.big,
    ...columnCollation(found),
  };
}

interface Pair {
  readonly left: ScalarExpr;
  readonly right: ScalarExpr;
  readonly collation: Collation;
}

/** PostgreSQL's row comparison: `=` and `<>` over every field, the rest from the left. */
function compareRows(cmp: Operator, pairs: readonly Pair[]): ScalarExpr {
  const compare = (operator: Operator, pair: Pair): ScalarExpr => ({
    op: "compare",
    cmp: operator,
    ...pair,
    type: BOOL,
  });
  const join = (op: "and" | "or", args: readonly ScalarExpr[]): ScalarExpr =>
    args.length === 1 && args[0] !== undefined ? args[0] : { op, args, type: BOOL };
  if (cmp === "=" || cmp === "<>")
    return join(
      cmp === "=" ? "and" : "or",
      pairs.map((pair) => compare(cmp, pair)),
    );
  const strict = cmp === "<" || cmp === "<=" ? "<" : ">";
  const [last, ...earlier] = [...pairs].reverse();
  if (last === undefined) throw new TypeError("A row test needs a column");
  return earlier.reduce<ScalarExpr>(
    (rest, pair) => join("or", [compare(strict, pair), join("and", [compare("=", pair), rest])]),
    compare(cmp, last),
  );
}

/** `test op ANY|ALL (inner)` with the values of `inner` in an init plan's array. */
export function arrayTest(
  request: {
    readonly test: Collated;
    readonly cmp: Operator;
    readonly quantifier: Quantifier;
    readonly named?: "=";
  },
  inner: LoweredRel,
  builder: PlanBuilder,
): Typed {
  if (inner.columns.length !== 1)
    throw new PlanningError("subquery must return only one column", "42601");
  const value = innerValue(inner, 0);
  const type = baseType(
    comparisonType([request.test, value], builder.parameters, request.named ?? request.cmp),
  );
  const collation = collationOf([request.test, value], "string comparison");
  const array = aggregateResult("array_agg", [type]);
  if (type.kind === "array" || array === null || !byteCollation(collation))
    throw unsupported("correlatedSubquery", "IN / ANY / ALL over a subquery of this type here");
  const name = inner.columns[0]?.name ?? "";
  const collected: Rel = {
    op: "aggregate",
    id: builder.id(),
    input: {
      op: "project",
      id: builder.id(),
      input: inner.rel,
      exprs: [coerce(value, type, "implicit", builder.parameters).expr],
      output: [{ name, type, nullable: true }],
    },
    groupBy: [],
    groupingSets: null,
    aggregates: [
      {
        fn: "array_agg",
        args: [column(0, type)],
        distinct: false,
        filter: null,
        orderBy: [],
        type: array,
      },
    ],
    output: [{ name, type: array, nullable: true }],
  };
  const init = builder.initPlan({
    rel: collected,
    columns: [{ name, type: array, nullable: true, big: false }],
  });
  const any = request.quantifier === "any";
  // Over no rows ARRAY_AGG is NULL, where ANY is FALSE and ALL is TRUE.
  return {
    expr: {
      op: "case",
      branches: [
        {
          when: { op: "isNull", negated: false, arg: init.expr, type: BOOL },
          then: boolLiteral(!any),
        },
      ],
      otherwise: {
        op: "call",
        fn: any ? "array_any" : "array_all",
        args: [
          coerce(request.test, type, "implicit", builder.parameters).expr,
          init.expr,
          textLiteral(request.cmp),
        ],
        type: BOOL,
      },
      type: BOOL,
    },
    nullable: true,
    big: false,
  };
}

/** Whether some row is left of any rows: a constant LIMIT above zero, or none, and no OFFSET. */
const keepsOne = ({ limit, offset }: Extract<Rel, { op: "limit" | "sort" }>): boolean =>
  offset === null && (limit === null || (limit.kind === "const" && limit.value >= 1));

/**
 * The rows of `block`, an EXISTS subquery, without what cannot change whether there is one:
 * PostgreSQL computes neither its select list nor its ORDER BY, DISTINCT or GROUP BY, which may
 * fail (`EXISTS (SELECT 1 / 0 FROM t)`), nor applies a constant LIMIT. It runs an aggregate, a
 * window or a set operation as written, and what a source in FROM sorts, groups or limits.
 */
export function rowsForExists(rows: Rel, block: CompiledQuery, builder: PlanBuilder): Rel {
  // A block that sorts by more than it selects is held in a block that selects.
  const { derived, alias } = block.base;
  const levels = derived !== undefined && isMinted(alias) ? [block, derived] : [block];
  const sorts = levels.some(({ orderBy }) => orderBy.length > 0);
  const groups = levels.some(({ groupBy }) => groupBy.length > 0);
  const limits = levels.some(({ limit }) => limit !== undefined);
  let read: Rel = rows;
  for (;;) {
    if (read.op === "limit") {
      if (!limits || !keepsOne(read)) break;
    } else if (read.op === "aggregate") {
      const { aggregates, groupBy, groupingSets } = read;
      if (!groups || aggregates.length > 0 || groupBy.length === 0 || groupingSets !== null) break;
    } else if (read.op === "sort") {
      // A sort that keeps the first rows holds the LIMIT itself.
      if (!sorts || !keepsOne(read)) break;
    } else if (read.op !== "project") break;
    read = read.input;
  }
  let source: Rel = read;
  while (source.op === "filter") source = source.input;
  const whole = source.op === "aggregate" || source.op === "window" || source.op === "setOp";
  if (whole || read === rows) return rows;
  return {
    op: "project",
    id: builder.id(),
    input: read,
    exprs: [boolLiteral(true)],
    output: [{ name: "exists", type: BOOL, nullable: false }],
  };
}
