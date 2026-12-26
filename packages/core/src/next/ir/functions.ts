/**
 * The scalar functions and operators of the IR: every `call.fn` lowering may emit, with its
 * overloads. Lowering resolves a SQL call against this table
 * (PostgreSQL's func_select_candidate: lower/coerce.ts `resolveFunction`) and emits the chosen
 * overload's argument types exactly, inserting `cast` nodes. The executor implements a kernel per
 * overload and refuses any other (`UnsupportedPlanError`, stage "execute"). The table is data so
 * both sides read one list; this file is the single authority for names, overloads, casts
 * (implicit and explicit), strictness, volatility and preferred types, and the executor binds
 * kernels to its entries.
 *
 * ## Semantics shared by every entry
 * - **Strict** unless listed in `NON_STRICT_FUNCTIONS`: any NULL argument gives NULL, without
 *   evaluating the kernel (so `1 / NULL` is NULL, not an error).
 * - **Errors are PostgreSQL's**: integer overflow 22003, division by zero 22012, invalid input
 *   22P02, value out of range 22008 for dates, and so on, at the type of the chosen overload
 *   (`int2 + int2` overflows at 32,767).
 * - **Volatile** functions (`VOLATILE_FUNCTIONS`) are evaluated once per row, in input order,
 *   and make the plan `volatile` (ir.ts `PhysicalPlan.volatile`).
 * - **Type variables.** `"T"` in an overload is one type shared by every `"T"` argument and the
 *   result (any type, including enums and arrays); lowering picks it as PostgreSQL picks a common
 *   type (UNION / CASE resolution) and casts each argument to it.
 * - **Heterogeneous arguments.** `"any"` keeps each input type independently (PostgreSQL's
 *   VARIADIC "any"); it never unifies JSON constructor members. Unknowns settle to text
 *   unless the overload requires a known polymorphic input (`unknown: "error"`).
 * - Comparison, boolean logic, NULL tests, CASE, IN lists and LIKE are IR nodes, not calls.
 *   `compare` and `inList` take operands of one base type (lowering casts to the common type);
 *   type modifiers may differ and are ignored: a VARCHAR(2) column compares with a `text`
 *   constant by value, never by truncating the constant, and
 *   NUMERIC(10, 2) with unconstrained NUMERIC by value. A `keyLookup` or `indexRange` key may
 *   likewise differ from its column only in modifiers. So no comparison overloads are listed.
 *
 * ## Casts (`cast` nodes)
 * Exactly the pairs `explicitCastAllowed` accepts; any other explicit CAST is 42846 at lowering
 * (`CAST(true AS date)`, `CAST(1 AS date)`, `CAST(1::int8 AS bool)`, as PostgreSQL). Semantics
 * are PostgreSQL's:
 * - float4/float8 → integer rounds to nearest, **ties to even** (`rint`: 2.5 → 2, 3.5 → 4,
 *   −2.5 → −2); numeric → integer and numeric → numeric(p, s) round half away from zero
 *   (2.5 → 3); out of range is 22003; text is parsed by the type's input function (22P02);
 * - `CAST` to VARCHAR(n) / CHAR(n) truncates; `cast.assignment` raises 22001 instead (ir.ts).
 * Implicit casts (applied without a CAST in the SQL) are `IMPLICIT_CASTS`; assignment casts
 * (values written to a column) additionally narrow among numeric types and accept any type into
 * text.
 */
import type { AggregateFn } from "./ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";

/** The SQL type names the table uses (PostgreSQL's), one per physical type family. */
export type SqlType =
  | "bool"
  | "int2"
  | "int4"
  | "int8"
  | "float4"
  | "float8"
  | "numeric"
  | "text"
  | "date"
  | "time"
  | "timestamp"
  | "timestamptz"
  | "interval"
  | "json"
  | "jsonb"
  | "uuid"
  | "bytea";

export interface Overload {
  readonly args: ReadonlyArray<SqlType | "T" | "any">;
  readonly result: SqlType | "T" | "array" | "element";
  /** The last argument repeats (`coalesce(T, T, …)`): one or more. */
  readonly variadic?: true;
  /** SQL/JSON defaults to JSONB if a value argument is JSONB; build_* stays fixed. */
  readonly jsonResult?: "values" | "arguments";
  /** Polymorphic single-value conversion cannot infer an unknown input. */
  readonly unknown?: "error";
  /** Array append/prepend keeps this argument's array type; the other is its element. */
  readonly arrayArgument?: 0 | 1;
}

const numericTypes = ["int2", "int4", "int8", "float4", "float8", "numeric"] as const;
const same = (types: readonly SqlType[], arity: number): Overload[] =>
  types.map((type) => ({ args: Array<SqlType>(arity).fill(type), result: type }));
/**
 * PostgreSQL's cross-width float operators (float48pl, float84pl, … for `+ - * /`): a real beside
 * a double precision computes and answers in double precision. With them, `real + integer`
 * resolves as PostgreSQL resolves it: the integer takes its category's preferred type, float8, so
 * float48pl wins over float4pl and the result is double precision. The float kernel reads a
 * real as its exact double.
 */
const crossFloat: Overload[] = [
  { args: ["float4", "float8"], result: "float8" },
  { args: ["float8", "float4"], result: "float8" },
];

type OArg = SqlType | "T" | "any";
type ORes = SqlType | "T" | "array" | "element";
const TYPE_CODES: Record<string, OArg | ORes> = {
  b: "bool",
  i2: "int2",
  i4: "int4",
  i8: "int8",
  f4: "float4",
  f8: "float8",
  n: "numeric",
  t: "text",
  d: "date",
  tm: "time",
  ts: "timestamp",
  tz: "timestamptz",
  iv: "interval",
  j: "json",
  jb: "jsonb",
  u: "uuid",
  by: "bytea",
  T: "T",
  a: "any",
  A: "array",
  E: "element",
};
const tc = (code: string): OArg | ORes => {
  const type = TYPE_CODES[code];
  if (type === undefined) throw new TypeError(`Unknown overload type code: ${code}`);
  return type;
};
const sig = (spec: string, extra?: Omit<Overload, "args" | "result">): Overload[] =>
  spec.split("|").map((entry) => {
    const [lhs = "", rhs = ""] = entry.split(">");
    const args = lhs === "" ? [] : (lhs.split(",").map(tc) as OArg[]);
    return { args, result: tc(rhs) as ORes, ...extra };
  });
const fnSame = (types: readonly SqlType[], arity = 1): Overload[] => same(types, arity);
const floatNum1 = fnSame(["float8", "numeric"], 1);
const float1 = sig("f8>f8");
const text1 = sig("t>t");
const textInt1 = sig("t,i4>t");
const text2Opt = sig("t>t|t,t>t");
const json3 = (res: string) => sig(`t,t>${res}|j,t>${res}|jb,t>${res}`);
const temporal2 = (res: string) =>
  sig(`t,d>${res}|t,tm>${res}|t,ts>${res}|t,tz>${res}|t,iv>${res}`);
const jsonCtor = (res: string, jsonResult?: "values" | "arguments"): Overload[] => [
  ...sig(`>${res}`),
  ...sig(`a>${res}`, { variadic: true, ...(jsonResult ? { jsonResult } : {}) }),
];
const arithBase = [...same(numericTypes, 2), ...crossFloat];

/** `fn` → overloads. Names are PostgreSQL's function names, or the operator's name below. */
export const FUNCTIONS: Readonly<Record<string, readonly Overload[]>> = {
  // AGAINST is a literal/owned TEXT parameter; document arguments remain row-dependent.
  fts_match: sig("t,a>b", { variadic: true }),
  json_record_value: sig("j,b>j"),
  json_record: [...sig("b,b>j"), ...sig("b,b,a>j", { variadic: true })],
  // PostgreSQL VARIADIC "any": independent argument types, including zero arguments.
  json_object: jsonCtor("j", "values"),
  jsonb_build_object: jsonCtor("jb"),
  jsonb_build_array: jsonCtor("jb"),
  to_jsonb: sig("a>jb", { unknown: "error" }),
  json_build_object: jsonCtor("j"),
  json_build_array: jsonCtor("j"),
  json_array: jsonCtor("j", "arguments"),
  to_json: sig("a>j", { unknown: "error" }),
  // SRFs bind through this table too; execution uses a relational series node.
  generate_series: sig(
    "i4,i4>i4|i8,i8>i8|n,n>n|i4,i4,i4>i4|i8,i8,i8>i8|n,n,n>n|ts,ts,iv>ts|tz,tz,iv>tz",
  ),
  // Operators: `+ - * / %`, unary `-`, and `||`.
  json_get: sig("j,t>j|j,i4>j|jb,t>jb|jb,i4>jb"),
  json_get_text: sig("j,t>t|j,i4>t|jb,t>t|jb,i4>t"),
  // `#>`, `#>>`, `@>`, `?`, `?|`, `?&`, `||` and `-` over JSON. A list ("any" here) is text[].
  json_extract_path: sig("j,a>j|jb,a>jb"),
  json_extract_path_text: sig("j,a>t|jb,a>t"),
  jsonb_contains: sig("jb,jb>b"),
  jsonb_exists: sig("jb,t>b"),
  jsonb_exists_any: sig("jb,a>b"),
  jsonb_exists_all: sig("jb,a>b"),
  jsonb_concat: sig("jb,jb>jb"),
  jsonb_delete: sig("jb,t>jb|jb,i4>jb"),
  jsonb_delete_keys: sig("jb,a>jb"),
  jsonb_set: sig("jb,a,jb,b>jb"),
  json_typeof: sig("j>t"),
  jsonb_typeof: sig("jb>t"),
  json_array_length: sig("j>i4"),
  jsonb_array_length: sig("jb>i4"),
  add: [
    ...arithBase,
    ...sig(
      "d,i4>d|i4,d>d|d,iv>ts|ts,iv>ts|tz,iv>tz|iv,d>ts|iv,ts>ts|iv,tz>tz|tm,iv>tm|iv,tm>tm|iv,iv>iv",
    ),
  ],
  sub: [
    ...arithBase,
    ...sig("d,d>i4|d,i4>d|d,iv>ts|ts,ts>iv|tz,tz>iv|ts,iv>ts|tz,iv>tz|tm,iv>tm|tm,tm>iv|iv,iv>iv"),
  ],
  mul: [...arithBase, ...sig("iv,f8>iv|f8,iv>iv")],
  /** Integer division truncates toward zero (PostgreSQL's int `/`). */
  div: [...arithBase, ...sig("iv,f8>iv")],
  mod: fnSame(["int2", "int4", "int8", "numeric"], 2),
  neg: [...fnSame(numericTypes, 1), ...sig("iv>iv")],
  /** `||` on text (PostgreSQL's textcat); a non-text operand is cast to text first. */
  textcat: sig("t,t>t"),
  array_cat: sig("T,T>T"),
  array_append: sig("T,a>T", { arrayArgument: 0 }),
  array_prepend: sig("a,T>T", { arrayArgument: 1 }),
  array_construct: sig("T>A", { variadic: true }),
  array_at: sig("T,i4>E"),
  // `any` is the array, and array_position's element: lower/array-functions.ts checks them.
  cardinality: sig("a>i4"),
  array_ndims: sig("a>i4"),
  array_length: sig("a,i4>i4"),
  array_lower: sig("a,i4>i4"),
  array_upper: sig("a,i4>i4"),
  array_position: sig("a,a>i4|a,a,i4>i4"),
  array_any: sig("a,a,t>b|a,a,t,t>b"),
  array_all: sig("a,a,t>b|a,a,t,t>b"),

  // Mathematical functions.
  abs: fnSame(numericTypes, 1),
  round: sig("f8>f8|n>n|n,i4>n"),
  trunc: sig("f8>f8|n>n|n,i4>n"),
  ceil: floatNum1,
  floor: floatNum1,
  sign: floatNum1,
  sqrt: floatNum1,
  exp: floatNum1,
  ln: floatNum1,
  log: sig("f8>f8|n>n|n,n>n"),
  log10: floatNum1,
  power: fnSame(["float8", "numeric"], 2),
  pi: sig(">f8"),
  cbrt: float1,
  int_div: sig("n,n>n"),
  width_bucket: sig("f8,f8,f8,i4>i4|n,n,n,i4>i4"),
  degrees: float1,
  radians: float1,
  sin: float1,
  cos: float1,
  tan: float1,
  asin: float1,
  acos: float1,
  atan: float1,
  atan2: sig("f8,f8>f8"),
  gcd: fnSame(["int4", "int8", "numeric"], 2),
  lcm: fnSame(["int4", "int8", "numeric"], 2),

  /** Internal: a variance aggregate's final over count(x), sum(x) and sum(x²), all numeric. */
  numeric_var_pop: sig("n,n,n>n"),
  numeric_var_samp: sig("n,n,n>n"),
  numeric_stddev_pop: sig("n,n,n>n"),
  numeric_stddev_samp: sig("n,n,n>n"),

  // String functions.
  lower: text1,
  upper: text1,
  /** The case functions under collation "C": only ASCII letters have a case. */
  lower_c: text1,
  upper_c: text1,
  initcap_c: text1,
  /** Characters (code points), not bytes. */
  length: sig("t>i4"),
  octet_length: sig("t>i4"),
  substr: sig("t,i4>t|t,i4,i4>t"),
  btrim: text2Opt,
  ltrim: text2Opt,
  rtrim: text2Opt,
  replace: sig("t,t,t>t"),
  strpos: sig("t,t>i4"),
  left: textInt1,
  right: textInt1,
  starts_with: sig("t,t>b"),
  concat: sig("a>t", { variadic: true }),
  concat_ws: [...sig("t>t"), ...sig("t,a>t", { variadic: true })],
  lpad: sig("t,i4>t|t,i4,t>t"),
  rpad: sig("t,i4>t|t,i4,t>t"),
  overlay: sig("t,t,i4>t|t,t,i4,i4>t"),
  md5: sig("t>t|by>t"),
  format: [...sig("t>t"), ...sig("t,a>t", { variadic: true })],
  reverse: text1,
  repeat: textInt1,
  initcap: text1,
  split_part: sig("t,t,i4>t"),
  translate: sig("t,t,t>t"),
  ascii: sig("t>i4"),
  chr: sig("i4>t"),
  to_hex: sig("i4>t|i8>t"),
  like_escape: sig("t,t>t"),
  quote_literal: text1,
  quote_ident: text1,
  num_nonnulls: sig("a>i4", { variadic: true }),
  num_nulls: sig("a>i4", { variadic: true }),
  regex_match: sig("t,t,t>b"),
  regexp_substr: sig("t,t>t"),
  regexp_replace: sig("t,t,t>t|t,t,t,t>t"),
  json_value: json3("t"),
  json_query: json3("jb"),
  json_exists: json3("b"),
  is_json: json3("b"),

  // Conditional expressions (non-strict, see `NON_STRICT_FUNCTIONS`).
  coalesce: sig("T>T", { variadic: true }),
  nullif: sig("T,T>T"),
  greatest: sig("T>T", { variadic: true }),
  least: sig("T>T", { variadic: true }),

  // Errors as values (see `KEEP_VALUE`).
  keep_value: sig("T>T"),
  keep_error: sig("a>t"),
  raise_kept: sig("T,t>T"),

  // Date and time. The unit or field is a text constant, as in PostgreSQL.
  date_trunc: sig("t,ts>ts|t,tz>tz|t,iv>iv"),
  /** EXTRACT(field FROM x): numeric, as PostgreSQL 14+ returns it. */
  extract: temporal2("n"),

  /** DATE_PART keeps PostgreSQL's float8 result, separately from EXTRACT's NUMERIC. */
  date_part: temporal2("f8"),

  make_date: sig("i4,i4,i4>d"),
  make_timestamp: sig("i4,i4,i4,i4,i4,f8>ts"),
  age: sig("ts,ts>iv|tz,tz>iv"),
  to_char: sig("ts,t>t|tz,t>t|i4,t>t|i8,t>t|f4,t>t|f8,t>t|n,t>t"),
  to_date: sig("t,t>d"),
  to_timestamp: sig("t,t>tz|f8>tz"),

  // Sequences: the sequence id is an int8 constant (access/catalog.ts `SequenceDef.id`).
  nextval: sig("i8>i8"),
  currval: sig("i8>i8"),

  // Volatile generators.
  random: sig(">f8"),
  gen_random_uuid: sig(">u"),
};

/**
 * What a plan does with the error of a row it computes before it knows whether the statement needs
 * the row: `keep_value(x)` is x, or NULL where x raises; `keep_error(x)` is that error as text, or
 * NULL; `raise_kept(x, error)` is x, and raises the error where there is one. Lowering alone makes
 * the calls (lower/kept-errors.ts).
 */
export const KEEP_VALUE = "keep_value";
export const KEEP_ERROR = "keep_error";
export const RAISE_KEPT = "raise_kept";
/** Stands between the code, SQLSTATE and message of an error's text. */
export const KEPT_ERROR_SEPARATOR = "\u0000";

/**
 * Functions that see NULL arguments: `coalesce` (first non-null), `greatest` / `least` (ignore
 * nulls; NULL only when every argument is), `nullif` (NULL first argument gives NULL; NULL
 * second gives the first). `nullif`'s result type is PostgreSQL's: the left operand type of the
 * resolved `=`, which is the first argument's type when both are integers or both floats (cross-
 * type `=` exists) and their common type otherwise; lowering casts back to the first argument's
 * type in the integer and float cases, so the call itself is always `nullif(T, T)`.
 */
export const NON_STRICT_FUNCTIONS: ReadonlySet<string> = new Set([
  "fts_match",
  "array_cat",
  "array_append",
  "array_prepend",
  "array_construct",
  "array_position",
  "array_any",
  "array_all",
  "json_record",
  "json_record_value",
  "json_build_object",
  "jsonb_build_object",
  "json_object",
  "json_build_array",
  "jsonb_build_array",
  "json_array",
  "coalesce",
  "greatest",
  "least",
  "nullif",
  "concat",
  "concat_ws",
  "format",
  "num_nonnulls",
  "num_nulls",
  KEEP_VALUE,
  KEEP_ERROR,
  RAISE_KEPT,
]);

/**
 * A long chain of operators as one flat call: the first argument is a text literal with the
 * functions to apply, separated by commas, and the rest are their operands. Each step takes the
 * value so far as its left operand and returns the type of the whole call. Lowering alone makes it
 * (lower/chains.ts), so it has no signature here.
 */
export const LEFT_FOLD = "left_fold";
/** The functions a `LEFT_FOLD` may apply. */
export const LEFT_FOLD_FUNCTIONS: ReadonlySet<string> = new Set([
  "add",
  "sub",
  "mul",
  "div",
  "mod",
]);

/** Evaluated once per row in input order; the plan is `volatile`. */
export const VOLATILE_FUNCTIONS: ReadonlySet<string> = new Set([
  "nextval",
  "random",
  "gen_random_uuid",
]);

/**
 * Calls an optimization must keep as written, once each and in place: the volatile functions, and
 * those that read or set a sequence or the clock.
 */
export const VOLATILE_OR_SEQUENCE_FUNCTIONS: ReadonlySet<string> = new Set([
  ...VOLATILE_FUNCTIONS,
  "currval",
  "lastval",
  "setval",
  "clock_timestamp",
  "timeofday",
]);

/**
 * PostgreSQL's implicit casts among the table's types (`pg_cast` with castcontext `i`), as
 * from → to. Lowering inserts them to match an overload or a common type; anything else needs an
 * explicit CAST in the SQL.
 */
export const IMPLICIT_CASTS: Readonly<Partial<Record<SqlType, readonly SqlType[]>>> = {
  int2: ["int4", "int8", "numeric", "float4", "float8"],
  int4: ["int8", "numeric", "float4", "float8"],
  int8: ["numeric", "float4", "float8"],
  numeric: ["float4", "float8"],
  float4: ["float8"],
  date: ["timestamp", "timestamptz"],
  timestamp: ["timestamptz"],
  time: ["interval"],
  json: ["jsonb"],
};

const NUMERIC_TYPES: readonly SqlType[] = ["int2", "int4", "int8", "float4", "float8", "numeric"];

/** Explicit casts beyond numeric ↔ numeric and anything ↔ text (`pg_cast` among these types). */
const EXPLICIT_CASTS: Readonly<Partial<Record<SqlType, readonly SqlType[]>>> = {
  bool: ["int4"],
  int4: ["bool"],
  date: ["timestamp", "timestamptz"],
  timestamp: ["date", "time", "timestamptz"],
  timestamptz: ["date", "time", "timestamp"],
  time: ["interval"],
  interval: ["time"],
  json: ["jsonb"],
  jsonb: ["json"],
};

/**
 * Whether `CAST(from AS to)` exists: the same base type, numeric ↔ numeric, to or from text
 * (PostgreSQL's I/O conversion casts), the pairs in `EXPLICIT_CASTS`, enums ↔ text, and arrays
 * whose elements cast. Anything else is 42846.
 */
export function explicitCastAllowed(from: PhysicalType, to: PhysicalType): boolean {
  if (from.kind === "enum" && to.kind === "enum") return samePhysicalType(from, to);
  if (from.kind === to.kind && from.kind !== "array") return true;
  if (from.kind === "text" || to.kind === "text") return true;
  if (from.kind === "array" && to.kind === "array")
    return explicitCastAllowed(from.element, to.element);
  const source = sqlTypeOf(from);
  const target = sqlTypeOf(to);
  if (source === null || target === null) return false;
  if (NUMERIC_TYPES.includes(source) && NUMERIC_TYPES.includes(target)) return true;
  return (EXPLICIT_CASTS[source] ?? []).includes(target);
}

/**
 * The preferred type of each category (`pg_type.typispreferred`), which wins ties in overload
 * resolution and common-type selection.
 */
export const PREFERRED_TYPES: ReadonlySet<SqlType> = new Set([
  "float8",
  "text",
  "timestamptz",
  "interval",
  "bool",
]);

/** The SQL type of a physical type, or null for types the table names only through `"T"`. */
export function sqlTypeOf(type: PhysicalType): SqlType | null {
  switch (type.kind) {
    case "bool":
      return "bool";
    case "int32":
      return type.bits === 16 ? "int2" : "int4";
    case "int64":
      return "int8";
    case "float32":
      return "float4";
    case "float64":
      return "float8";
    case "decimal":
      return "numeric";
    case "text":
      return "text";
    case "date":
      return "date";
    case "time":
      return "time";
    case "timestamp":
      return type.zoned ? "timestamptz" : "timestamp";
    case "interval":
      return "interval";
    case "json":
      return type.binary ? "jsonb" : "json";
    case "uuid":
      return "uuid";
    case "bytes":
      return "bytea";
    case "enum":
    case "array":
    case "locator":
      return null;
  }
}

/** The physical type an overload's SQL type stands for (numeric unconstrained, text unbounded). */
export function physicalTypeOfSql(type: SqlType): PhysicalType {
  switch (type) {
    case "bool":
      return { kind: "bool" };
    case "int2":
      return { kind: "int32", bits: 16 };
    case "int4":
      return { kind: "int32", bits: 32 };
    case "int8":
      return { kind: "int64" };
    case "float4":
      return { kind: "float32" };
    case "float8":
      return { kind: "float64" };
    case "numeric":
      return { kind: "decimal", precision: null, scale: null };
    case "text":
      return { kind: "text" };
    case "date":
      return { kind: "date" };
    case "time":
      return { kind: "time" };
    case "timestamp":
      return { kind: "timestamp", zoned: false };
    case "timestamptz":
      return { kind: "timestamp", zoned: true };
    case "interval":
      return { kind: "interval" };
    case "json":
      return { kind: "json", binary: false };
    case "jsonb":
      return { kind: "json", binary: true };
    case "uuid":
      return { kind: "uuid" };
    case "bytea":
      return { kind: "bytes" };
  }
}

/** An aggregate's argument pattern: a SQL type, `"T"` (any type), or T bound to an enum/array. */
export type AggregateArg = SqlType | "T" | "any" | "anyenum" | "anyarray";

/** One overload of an aggregate (ir.ts `AggregateFn`). */
export interface AggregateOverload {
  readonly args: readonly AggregateArg[];
  /** Ordered-set aggregates: the type of the one WITHIN GROUP (ORDER BY …) key. */
  readonly within?: AggregateArg;
  /**
   * The result: a SQL type, T, an array of T, or an exact physical type where the IR fixes a
   * modifier (`sum(int8)` is numeric with scale 0).
   */
  readonly result: SqlType | "T" | "T[]" | PhysicalType;
}

/** The types `min` and `max` order (PostgreSQL's btree opclasses with a min/max aggregate). */
const MIN_MAX_TYPES: readonly SqlType[] = [
  ...numericTypes,
  "text",
  "date",
  "time",
  "timestamp",
  "timestamptz",
  "interval",
  "bytea",
];

const FLOAT_VARIANCE: readonly AggregateOverload[] = [
  { args: ["float4"], result: "float8" },
  { args: ["float8"], result: "float8" },
];

/**
 * Every aggregate the IR names, with its overloads (the single authority read by
 * lowering's typing and by the plan checker). As in PostgreSQL, `avg` of integers is numeric,
 * `avg` of floats is double precision, and `sum(int8)` is numeric with scale 0. There are no
 * `min` / `max` over bool, json, jsonb or uuid, as
 * in PostgreSQL (42883).
 */
export const AGGREGATES: Readonly<Record<AggregateFn, readonly AggregateOverload[]>> = {
  count_star: [{ args: [], result: "int8" }],
  count: [{ args: ["T"], result: "int8" }],
  sum: [
    { args: ["int2"], result: "int8" },
    { args: ["int4"], result: "int8" },
    { args: ["int8"], result: { kind: "decimal", precision: null, scale: 0 } },
    { args: ["numeric"], result: "numeric" },
    { args: ["float4"], result: "float4" },
    { args: ["float8"], result: "float8" },
    { args: ["interval"], result: "interval" },
  ],
  avg: [
    { args: ["int2"], result: "numeric" },
    { args: ["int4"], result: "numeric" },
    { args: ["int8"], result: "numeric" },
    { args: ["float4"], result: "float8" },
    { args: ["float8"], result: "float8" },
    { args: ["numeric"], result: "numeric" },
    { args: ["interval"], result: "interval" },
  ],
  // Over floats only: lowering builds the integer and numeric forms from exact sums.
  var_pop: FLOAT_VARIANCE,
  var_samp: FLOAT_VARIANCE,
  stddev_pop: FLOAT_VARIANCE,
  stddev_samp: FLOAT_VARIANCE,
  min: [
    ...MIN_MAX_TYPES.map((type) => ({ args: [type], result: type })),
    { args: ["anyenum"], result: "T" },
    { args: ["anyarray"], result: "T" },
  ],
  max: [
    ...MIN_MAX_TYPES.map((type) => ({ args: [type], result: type })),
    { args: ["anyenum"], result: "T" },
    { args: ["anyarray"], result: "T" },
  ],
  bool_and: [{ args: ["bool"], result: "bool" }],
  bool_or: [{ args: ["bool"], result: "bool" }],
  string_agg: [
    { args: ["text", "text"], result: "text" },
    { args: ["bytea", "bytea"], result: "bytea" },
  ],
  array_agg: [{ args: ["T"], result: "T[]" }],
  json_agg: [{ args: ["T"], result: "json" }],
  jsonb_agg: [{ args: ["T"], result: "jsonb" }],
  json_object_agg: [{ args: ["any", "any"], result: "json" }],
  jsonb_object_agg: [{ args: ["any", "any"], result: "jsonb" }],
  percentile_cont: [
    { args: ["float8"], within: "float8", result: "float8" },
    { args: ["float8"], within: "interval", result: "interval" },
  ],
  percentile_disc: [{ args: ["float8"], within: "T", result: "T" }],
  mode: [{ args: [], within: "T", result: "T" }],
  single_value: [{ args: ["T"], result: "T" }],
};

/** Base types for overload matching: numeric modifiers and text widths are ignored. */
function aggregateBase(type: PhysicalType): PhysicalType {
  if (type.kind === "decimal") return { kind: "decimal", precision: null, scale: null };
  if (type.kind === "text") return { kind: "text" };
  return type;
}

/**
 * The result type of `fn` over arguments (and a WITHIN GROUP key) of these types, by the
 * overload they match exactly (lowering casts to an overload's types first), or null when no
 * overload takes them.
 */
export function aggregateResult(
  fn: AggregateFn,
  args: readonly PhysicalType[],
  within?: PhysicalType,
): PhysicalType | null {
  const same = (a: PhysicalType, b: PhysicalType) =>
    samePhysicalType(aggregateBase(a), aggregateBase(b));
  for (const overload of AGGREGATES[fn]) {
    if (overload.args.length !== args.length) continue;
    if ((overload.within === undefined) !== (within === undefined)) continue;
    let bound: PhysicalType | undefined;
    const binds = (pattern: AggregateArg, actual: PhysicalType): boolean => {
      if (pattern === "any") return true;
      if (pattern === "T" || pattern === "anyenum" || pattern === "anyarray") {
        if (pattern === "anyenum" && actual.kind !== "enum") return false;
        if (pattern === "anyarray" && actual.kind !== "array") return false;
        bound ??= actual;
        return same(bound, actual);
      }
      return sqlTypeOf(actual) === pattern;
    };
    if (!overload.args.every((pattern, index) => binds(pattern, args[index] ?? { kind: "bool" })))
      continue;
    if (overload.within !== undefined && within !== undefined && !binds(overload.within, within))
      continue;
    const result = overload.result;
    if (result === "T") {
      if (bound !== undefined) return bound;
      continue;
    }
    if (result === "T[]") {
      if (bound !== undefined)
        return bound.kind === "array" ? bound : { kind: "array", element: bound };
      continue;
    }
    return typeof result === "string" ? physicalTypeOfSql(result) : result;
  }
  return null;
}

/**
 * The argument type a one-argument aggregate call resolves to, as PostgreSQL's
 * func_select_candidate does: the argument's own type when an overload takes it, else the one
 * overload argument it implicitly casts to (`sum(time)` is `sum(interval)`), else null (42883).
 * Several reachable overloads resolve to the preferred type of the argument's category, if one.
 */
export function aggregateArgument(fn: AggregateFn, arg: PhysicalType): PhysicalType | null {
  if (aggregateResult(fn, [arg]) !== null) return arg;
  const source = sqlTypeOf(arg);
  if (source === null) return null;
  const reachable = new Set(IMPLICIT_CASTS[source] ?? []);
  const targets = [
    ...new Set(
      AGGREGATES[fn].flatMap((overload) => {
        const [only] = overload.args;
        return overload.args.length === 1 &&
          overload.within === undefined &&
          only !== undefined &&
          only !== "T" &&
          only !== "any" &&
          only !== "anyenum" &&
          only !== "anyarray" &&
          reachable.has(only)
          ? [only]
          : [];
      }),
    ),
  ];
  const preferred = targets.filter((type) => PREFERRED_TYPES.has(type));
  const target =
    targets.length === 1 ? targets[0] : preferred.length === 1 ? preferred[0] : undefined;
  return target === undefined ? null : physicalTypeOfSql(target);
}
