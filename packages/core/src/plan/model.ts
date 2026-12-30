import type { FtsStats } from "../full-text/semantics.js";
export type { FtsStats } from "../full-text/semantics.js";
/**
 * The dependency-light logical plan shared by the SQL compiler, optimizer, vector executor, and
 * external typed-query builders. Keep executable parser/engine code out of this module: importing
 * these types must never create a runtime dependency edge.
 */
import type { SqlDomain } from "../storage/types.js";

export type QueryValue = boolean | number | string | Date | null;
/**
 * A value bound to one `?` or `$n` placeholder. An array binds only where PostgreSQL takes an
 * array operand — `expr = ANY($1)`, `expr <> ALL($1)` — and is how one placeholder carries a
 * whole IN list.
 */
export type QueryParameter = QueryValue | readonly QueryValue[];

export type BinaryOperator = "+" | "-" | "*" | "/" | "%" | "||";
export type ComparisonOperator = "=" | "!=" | "<>" | ">" | ">=" | "<" | "<=";
export type AggregateName =
  | "COUNT"
  | "SUM"
  | "AVG"
  | "VAR_POP"
  | "VAR_SAMP"
  | "STDDEV_POP"
  | "STDDEV_SAMP"
  | "MIN"
  | "MAX"
  | "BOOL_AND"
  | "BOOL_OR"
  | "JSON_ARRAYAGG"
  | "STRING_AGG"
  /**
   * Ordered-set aggregates, `f(direct) WITHIN GROUP (ORDER BY x)`: the sorted input is
   * `arguments[0]` (also the one `aggregateOrderBy` term, which carries the direction), and a
   * percentile's fraction is `arguments[1]`.
   */
  | "PERCENTILE_CONT"
  | "PERCENTILE_DISC"
  | "MODE"
  /** Optimizer-only aggregate that enforces scalar-subquery cardinality. */
  | "MINNOW_SINGLE_VALUE";
export type ScalarFunctionName =
  | "ROUND"
  | "COALESCE"
  | "DATE_TRUNC"
  | "DATE_ADD"
  | "UPPER"
  | "LOWER"
  | "LENGTH"
  | "ABS"
  | "TRIM"
  | "LTRIM"
  | "RTRIM"
  | "SUBSTR"
  | "REPLACE"
  | "INSTR"
  | "NULLIF"
  | "GREATEST"
  | "LEAST"
  | "FLOOR"
  | "CEIL"
  | "MOD"
  | "POWER"
  | "SQRT"
  | "EXTRACT"
  | "CAST"
  | "OCTET_LENGTH"
  | "LPAD"
  | "RPAD"
  | "OVERLAY"
  | "CURRENT_DATE"
  | "CURRENT_TIMESTAMP"
  | "LOCALTIME"
  | "GROUPING"
  | "JSON_VALUE"
  | "JSON_QUERY"
  | "JSON_EXISTS"
  | "JSON_OBJECT"
  | "JSON_ARRAY"
  | "TO_JSON"
  | "IS_JSON"
  | "MINNOW_ARRAY_AT"
  /** A cast to an array type, `[operand, element type]`. */
  | "MINNOW_ARRAY_CAST"
  | "MINNOW_ARRAY_FROM_JSON"
  | "MINNOW_ARRAY_ELEMENT"
  | "ARRAY"
  /** Parser-produced `->` JSON member/element access returning a JSON value. */
  | "MINNOW_JSON_GET"
  /** Parser-produced `->>` JSON member/element access returning text. */
  | "MINNOW_JSON_GET_TEXT"
  /** Optimizer-only, prefix-free equality key for hashable multi-column decorrelation. */
  | "MINNOW_TUPLE_KEY"
  /** Parser-produced wrapper carrying one explicit collation through ordering/comparison. */
  | "MINNOW_COLLATE"
  /** Parser-produced long `a + b - c …` or `a || b || …` as one flat call (query.ts). */
  | "MINNOW_OPERATOR_CHAIN"
  /** Optimizer-only: a number a group is joined to a float by, as a float (float-keys.ts). */
  | "MINNOW_FLOAT_KEY"
  /**
   * Compiler-produced wrapper around a `timestamp without time zone` operand of a text or JSON
   * rendering: renders its Date without the `+00` a `timestamp with time zone` carries. The
   * second argument is the literal style, "text" or "json"; any other value passes through.
   */
  | "MINNOW_TIMESTAMP_TEXT"
  /**
   * Compiler-produced TO_CHAR over a `timestamp without time zone`: the same template, with the
   * TZ field written as nothing, as PostgreSQL writes it for a value with no zone.
   */
  | "MINNOW_TO_CHAR_LOCAL"
  | "NEXTVAL"
  | "CURRVAL"
  | "RANDOM"
  | "GEN_RANDOM_UUID"
  /** Table-driven PostgreSQL string, math, datetime, regex, and formatting functions. */
  | "CONCAT"
  | "CONCAT_WS"
  | "LEFT"
  | "RIGHT"
  | "REVERSE"
  | "REPEAT"
  | "INITCAP"
  | "SPLIT_PART"
  | "STRPOS"
  | "STARTS_WITH"
  | "TRANSLATE"
  | "ASCII"
  | "CHR"
  | "BTRIM"
  | "MD5"
  | "REGEXP_SUBSTR"
  | "NUM_NONNULLS"
  | "NUM_NULLS"
  | "GCD"
  | "LCM"
  | "TO_HEX"
  | "QUOTE_LITERAL"
  | "QUOTE_IDENT"
  | "FORMAT"
  | "REGEXP_REPLACE"
  | "MINNOW_REGEX_MATCH"
  /** Parser-produced: `[pattern, escape]`, the pattern rewritten to escape with a backslash. */
  | "MINNOW_LIKE_ESCAPE"
  | "EXP"
  | "LN"
  | "LOG"
  | "LOG10"
  | "SIGN"
  | "TRUNC"
  | "PI"
  | "CBRT"
  | "DIV"
  | "WIDTH_BUCKET"
  | "SIN"
  | "COS"
  | "TAN"
  | "ASIN"
  | "ACOS"
  | "ATAN"
  | "ATAN2"
  | "DEGREES"
  | "RADIANS"
  | "TO_CHAR"
  | "TO_DATE"
  | "TO_TIMESTAMP"
  | "MAKE_DATE"
  | "MAKE_TIMESTAMP"
  /** `date_add(value, interval)` as written; DATE_ADD is the parser's `value ± INTERVAL '…'`. */
  | "MINNOW_DATE_ADD"
  | "DATE_SUBTRACT"
  | "AGE"
  | "JSON_TYPEOF"
  | "JSONB_TYPEOF"
  | "JSON_ARRAY_LENGTH"
  | "JSONB_ARRAY_LENGTH"
  | "JSONB_SET"
  | "CARDINALITY"
  | "ARRAY_NDIMS"
  | "ARRAY_LENGTH"
  | "ARRAY_LOWER"
  | "ARRAY_UPPER"
  | "ARRAY_POSITION"
  | "MINNOW_JSON_PATH"
  | "MINNOW_JSON_PATH_TEXT"
  | "MINNOW_JSONB_CONTAINS"
  | "MINNOW_JSONB_CONTAINED"
  | "MINNOW_JSONB_EXISTS"
  | "MINNOW_JSONB_EXISTS_ANY"
  | "MINNOW_JSONB_EXISTS_ALL"
  | "MINNOW_JSON_ROWS";

/** PostgreSQL's name of a declared numeric type. */
export type DeclaredNumericTypeName =
  "smallint" | "integer" | "bigint" | "real" | "double precision";

/** A declared VARCHAR(n) (`fixed` false) or CHAR(n) width. */
export interface DeclaredTextLength {
  length: number;
  fixed: boolean;
}

export type Expression =
  | {
      kind: "literal";
      value: QueryValue;
      internalSqlValue?: true;
      sqlDomain?: SqlDomain;
      /**
       * A numeric constant's exact source digits, kept when the value survives the number
       * boundary but the spelling carries more (`1.000000000000000000000000` is the number 1
       * with display scale 24).
       * Constant folding reads these so seeded arithmetic runs in exact decimal space, the way
       * PostgreSQL types every decimal constant NUMERIC before evaluating it.
       */
      exactText?: string;
      /**
       * Written with a decimal point or exponent, or folded from such a constant: PostgreSQL
       * types it NUMERIC, so it is never an integer operand even when its value is whole
       * (`7 / 2.0` is 3.5 where `7 / 2` is 3).
       */
      decimal?: true;
      /**
       * A TIMESTAMP-typed constant (`TIMESTAMP '…'`, or a constant expression folded to a
       * timestamp). Beside a DATE column it promotes the DATE to midnight, as PostgreSQL does,
       * where a placeholder's Date has no type of its own and reads as the DATE.
       */
      timestamp?: true;
      /**
       * With `timestamp`: a constant folded from a `timestamp with time zone` expression
       * (`CAST('…' AS TIMESTAMPTZ)`, `TO_TIMESTAMP(0)`). The instant is the same; its text keeps
       * the `+00` a TIMESTAMP constant's text does not carry.
       */
      zoned?: true;
      /** On a numeric or character CAST target. */
      declaredTypeName?: DeclaredNumericTypeName;
      declaredLength?: DeclaredTextLength;
      /**
       * On a CAST target: this is a JSON_TABLE cell. Text that the type's input refuses (22xxx) is
       * NULL (`NULL ON ERROR`), and JSON has the spelling JSONB gives it.
       */
      jsonTable?: true;
    }
  /** A `?` or `$n` placeholder; `index` is 0-based. Replaced by a literal at bind time. */
  | { kind: "parameter"; index: number }
  | { kind: "column"; reference: string }
  /** `*`, or `alias.*` when `table` is set. */
  | { kind: "wildcard"; table?: string }
  | {
      kind: "binary";
      operator: BinaryOperator;
      left: Expression;
      right: Expression;
      /**
       * Both operands are integer-typed: arithmetic checks the safe-integer range and `/` truncates toward zero as
       * PostgreSQL's integer `/` does. Set by the compiler for constants and by catalog
       * binding for columns; absent, `/` is ordinary Float64 or exact-NUMERIC division.
       */
      integer?: true;
    }
  | {
      kind: "call";
      name: AggregateName | ScalarFunctionName;
      arguments: Expression[];
      /**
       * `clock_timestamp()`, which PostgreSQL reads again for each row. Here it is the statement's
       * time (`CURRENT_TIMESTAMP`), but ADD COLUMN must not give every row one value for it.
       */
      advancingClock?: true;
      distinct?: boolean;
      aggregateOrderBy?: Array<{
        expression: Expression;
        direction: "asc" | "desc";
        nulls?: "first" | "last";
      }>;
      /**
       * AVG over a declared-scale NUMERIC column: the argument's declared scale, annotated by a
       * schema-aware pass before execution. PostgreSQL floors its quotient scale at the summed
       * operand's display scale; canonical NUMERIC encoding strips trailing zeros, so without
       * this the internal division cannot know the digits the declared scale will render.
       */
      avgArgumentScale?: number;
      /** SUM/AVG argument has SQL integer type; whole-valued DOUBLE inputs do not. */
      integerArgument?: true;
      /** Declared NUMERIC scales retained by text-rendering scalar arguments. */
      argumentDisplayScales?: Array<number | null>;
    }
  | { kind: "list"; items: Expression[] }
  | { kind: "subquery"; block: CompiledQuery }
  | {
      kind: "condition";
      operator: PredicateOperator;
      left: Expression;
      right: Expression;
      escape?: string;
    }
  | { kind: "logical"; operator: "and" | "or"; left: Expression; right: Expression }
  | { kind: "not"; operand: Expression }
  | { kind: "exists"; block: CompiledQuery; negated: boolean }
  | {
      kind: "case";
      branches: Array<{ when: Expression; then: Expression }>;
      otherwise?: Expression;
    }
  | {
      kind: "window";
      name: WindowFunctionName;
      partitionBy: Expression[];
      orderBy: Array<{
        expression: Expression;
        direction: "asc" | "desc";
        nulls?: "first" | "last";
      }>;
      argument?: Expression;
      offset?: number;
      fallback?: QueryValue;
      frame?: WindowFrame;
    }
  | {
      kind: "fts";
      op: "match" | "bm25";
      /** Column references forming the document, or `*` for all searchable scan columns. */
      columns: Expression[] | "*";
      query: string;
      queryParameter?: number;
      stats?: FtsStats;
    };

export type WindowFunctionName =
  | "ROW_NUMBER"
  | "RANK"
  | "DENSE_RANK"
  | "PERCENT_RANK"
  | "CUME_DIST"
  | "NTILE"
  | "LAG"
  | "LEAD"
  | "FIRST_VALUE"
  | "LAST_VALUE"
  | "NTH_VALUE"
  | AggregateName;

export interface WindowFrameBound {
  kind: "unbounded-preceding" | "preceding" | "current-row" | "following" | "unbounded-following";
  offset?: number;
}

export type WindowFrameExclusion = "no-others" | "current-row" | "group" | "ties";

export interface WindowFrame {
  unit: "rows" | "range" | "groups";
  start: WindowFrameBound;
  end: WindowFrameBound;
  exclude?: WindowFrameExclusion;
}

export interface WindowSpec {
  alias: string;
  name: WindowFunctionName;
  partitionAliases: string[];
  orderAliases: Array<{ alias: string; direction: "asc" | "desc"; nulls?: "first" | "last" }>;
  argumentAlias?: string;
  /** SUM/AVG argument has SQL integer type. */
  integerArgument?: true;
  offset?: number;
  fallback?: QueryValue;
  frame?: WindowFrame;
}

export interface SelectItem {
  expression: Expression;
  alias: string;
}

export interface TableSource {
  table: string;
  alias: string;
  /** The one-row source of a block with no FROM, not a relation of that name. */
  noFrom?: true;
  /** The self-reference in a recursive step. */
  workTable?: true;
  /** That reference's column names: those of `t AS x(a, b)`, then the CTE's. */
  workColumns?: string[];
  derived?: CompiledQuery;
  /**
   * A set operation of `blocks`. `values` marks the rows of one VALUES list, which
   * PostgreSQL's messages name VALUES; a UNION of VALUES lists is a UNION.
   */
  union?: { blocks: CompiledQuery[]; ops: SetOperator[]; values?: true };
  recursive?: RecursiveCte;
  windowed?: { block: CompiledQuery; windows: WindowSpec[] };
  columnAliases?: string[];
  lateral?: true;
  /** A CTE whose rows every reference reads, computed once. */
  cte?: SharedCte;
}

/**
 * A CTE that calls a volatile function, or whose copies would make the plan too large. PostgreSQL
 * computes a volatile one once and never inlines it, so a reference is a source of its own, named
 * by `name`, with no copy of the query: every reference, and every copy of one, holds the same
 * `body`.
 */
export interface SharedCte {
  /** Unique in the process (engine/minted-names.ts). */
  readonly name: string;
  readonly body: CompiledQuery;
  /** Computed once for the size of its copies (`copyLimits`): it calls no volatile function. */
  readonly large?: true;
  /** The rows of a subquery that became a join, not of a WITH: its columns have minted names. */
  readonly ofJoin?: true;
  /** The volatile rows that several grouping sets group, not of a WITH: minted names as well. */
  readonly ofGroups?: true;
  /** Its WITH stands in no subquery, so there is no outer row it could read. */
  readonly alone?: true;
  /** Its WITH stands in a subquery of a subquery. */
  readonly deep?: true;
}

export interface JoinPlan extends TableSource {
  kind: "inner" | "left" | "semi" | "anti";
  left: Expression;
  right: Expression;
  on?: Expression;
  full?: boolean;
  natural?: boolean;
  /**
   * `JOIN t USING (a, b)`: the named columns. Each is one merged column of the join, as in
   * PostgreSQL, so an unqualified `a` names the left side's value; schema binding resolves the
   * references and the left owner of each name (mergeJoinColumns).
   */
  using?: string[];
  /**
   * Constraints a LEFT join's own key inherits from WHERE constants on the preserved key it
   * equals (`WHERE c.id = 5` with `ON d.customer_id = c.id` gives `d.customer_id = 5`). Every
   * surviving outer row satisfies the constant, so no row of this side outside it can match one.
   * They are never evaluated: input preparation may use them to read fewer rows of this side.
   */
  inputHints?: Predicate[];
}

/**
 * A cross join rides the nested-loop inner-join path with a condition every row pair satisfies:
 * 1 = 1 over null literal key expressions. Producers build the shape with crossJoinPlan and
 * consumers recognize it with isCrossJoinPlan, so the encoding lives in exactly one place.
 */
export function crossJoinPlan(source: TableSource): JoinPlan {
  return {
    ...source,
    kind: "inner",
    left: { kind: "literal", value: null },
    right: { kind: "literal", value: null },
    on: {
      kind: "condition",
      operator: "=",
      left: { kind: "literal", value: 1 },
      right: { kind: "literal", value: 1 },
    },
  };
}

export function isCrossJoinPlan(join: JoinPlan): boolean {
  const condition = join.on;
  return (
    join.kind === "inner" &&
    condition?.kind === "condition" &&
    condition.operator === "=" &&
    condition.left.kind === "literal" &&
    condition.left.value === 1 &&
    condition.right.kind === "literal" &&
    condition.right.value === 1
  );
}

export type SetOperator =
  "union" | "union all" | "intersect" | "intersect all" | "except" | "except all";

export interface RecursiveCte {
  /** Its name in the statement, for messages. */
  name?: string;
  reference: string;
  base: CompiledQuery;
  step: CompiledQuery;
  all: boolean;
  /**
   * Set when this recursion is GENERATE_SERIES over integers or timestamps: the base block
   * selects the start, stop, and step, and the step block adds the step while within stop. An
   * executor may run the base block once and produce every row in one loop; base and step remain
   * the definition.
   */
  series?: "integer" | "timestamp";
  /**
   * Set when this source is a set-returning JSON function: `base` only names its
   * columns, and nothing recurses (engine/json-row-sources.ts).
   */
  rows?: {
    binary: boolean;
    rows: "elements" | "members" | "keys";
    text: boolean;
    ordinality: boolean;
  };
}

export type PredicateOperator =
  | ComparisonOperator
  | `${ComparisonOperator} ANY`
  | `${ComparisonOperator} ALL`
  | "IN"
  | "NOT IN"
  | "IS NULL"
  | "IS NOT NULL"
  | "LIKE"
  | "NOT LIKE"
  | "ILIKE"
  | "NOT ILIKE"
  | "SIMILAR TO"
  | "NOT SIMILAR TO"
  | "IS DISTINCT FROM"
  | "IS NOT DISTINCT FROM"
  | "IS TRUE";

export interface Predicate {
  left: Expression;
  operator: PredicateOperator;
  right: Expression;
  escape?: string;
}

/** The dependency-free sentinel for a FROM-less SELECT. */
export const DUAL_TABLE = "(dual)";

/** A SELECT row-lock strength, as PostgreSQL names it. */
export type RowLocking = "UPDATE" | "NO KEY UPDATE" | "SHARE" | "KEY SHARE";

export interface CompiledQuery {
  sql: string;
  base: TableSource;
  joins: JoinPlan[];
  select: SelectItem[];
  predicates: Predicate[];
  groupBy: Expression[];
  having: Predicate[];
  orderBy: Array<{
    expression: Expression;
    direction: "asc" | "desc";
    nulls?: "first" | "last";
  }>;
  limit?: number;
  offset?: number;
  /**
   * A SELECT whose output width depends on an input wildcard. The parser preserves the raw
   * shape until source schemas are available; the schema-binding pass then expands the
   * wildcard and runs the ordinary SELECT lowering exactly once.
   */
  pendingSelectShape?: {
    distinct: boolean;
    groupingSets?: Expression[][];
  };
  /** Positional output names whose count cannot be checked until a wildcard is expanded. */
  pendingOutputAliases?: {
    columns: string[];
    sourceName: string;
  };
  /** A compound tail whose ORDER BY ordinals depend on its first member's wildcard width. */
  pendingSetOrder?: true;
  /** Preserve `{ optimize: false }` after a deferred wildcard shape becomes concrete. */
  preserveUnoptimizedShape?: true;
  /**
   * Set by the optimizer on the plan it returns. Parameter binding applies the value-dependent
   * rewrites (calendar equalities) only to optimized plans, so `{ optimize: false }` stays the
   * untouched oracle for them.
   */
  optimized?: true;
  distinctWildcard?: boolean;
  limitParameter?: number;
  offsetParameter?: number;
  /** Optimizer-relocated LIMIT placeholders that still need bind-time numeric/range validation. */
  limitValidationParameters?: number[];
  /** Optimizer-relocated OFFSET placeholders that still need bind-time numeric/range validation. */
  offsetValidationParameters?: number[];
  limitWithTies?: boolean;
  parameterCount?: number;
  usesStatementDatetime?: boolean;
  usesSequenceCalls?: boolean;
  /**
   * The strongest `FOR UPDATE | NO KEY UPDATE | SHARE | KEY SHARE` row lock the statement asks
   * for over a real source. Locks are ignored (one session), but a read-only transaction
   * refuses them, as PostgreSQL does.
   */
  rowLocking?: RowLocking;
  /** Referenced CTE bodies, including recursive base and step, retained for admission/view expansion.
   * A reference from an unused CTE still counts (PostgreSQL SS_process_ctes).
   */
  rowLockingCtes?: readonly CompiledQuery[];
  usesVolatileFunctions?: boolean;
}

/** ORDER BY / LIMIT / OFFSET tail of a select or set operation. */
export interface SelectTail {
  orderBy: CompiledQuery["orderBy"];
  limit?: number;
  offset?: number;
  limitParameter?: number;
  offsetParameter?: number;
  limitWithTies?: boolean;
}
