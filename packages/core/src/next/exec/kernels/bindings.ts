/**
 * Kernel bindings onto ir/functions.ts: that table is the one authority for function
 * names, overloads and casts; this file says, for each of its entries, which kernel implements it
 * or that the executor refuses it, with a construct key. No second list of functions.
 *
 * - `FUNCTION_BINDINGS[fn]` is either one binding for every overload of `fn`, or one per overload,
 *   keyed by `overloadKey` (`"int4,int4"`, `"T…"` for a variadic `T`). bindings.test.ts fails when
 *   an entry of `FUNCTIONS` has no binding, when a binding names no entry, and when a kernel
 *   binding does not compile and evaluate.
 * - A kernel over a type variable `"T"` lists the physical kinds it takes (`kinds`); any other `T`
 *   is refused with the same construct key.
 * - Casts: every pair `explicitCastAllowed` accepts (between the table's SQL types) has a kernel
 *   in `compileCast` or a refusal in `CAST_REFUSALS`; the test checks both directions.
 * - A refusal is `UnsupportedPlanError` with `stage: "execute"` and the binding's `construct` key:
 *   `"function"` (lowering's key for an overload with no kernel, lower/errors.ts) or `"cast"`.
 */
import { FUNCTIONS, type Overload, type SqlType, sqlTypeOf } from "../../ir/functions.js";
import type { PhysicalKind, PhysicalType } from "../../types.js";
import { UnsupportedPlanError } from "../errors.js";

/** The call kernels compile.ts dispatches to. */
type CallKernel =
  | "arith"
  | "neg"
  | "coalesce"
  | "nullif"
  | "numericRound"
  | "math"
  | "text"
  | "extremum"
  | "dateTrunc"
  | "temporalSub"
  | "timeArith"
  | "intervalArith"
  | "calendarAdd"
  | "intervalExtract"
  | "temporalExtract"
  | "temporalFn"
  | "json"
  | "jsonInspect"
  | "arrayInspect"
  | "jsonEdit"
  | "sqlJson"
  | "regex"
  | "array"
  | "fts"
  | "concat"
  | "keptError"
  | "volatile"
  | "sequence";

export type Binding =
  | {
      readonly kernel: CallKernel;
      /** For overloads over `"T"`: the physical kinds the kernel takes (others are refused). */
      readonly kinds?: ReadonlySet<PhysicalKind>;
    }
  | { readonly refused: string; readonly construct: "function" };

/** One binding per overload of a function, keyed by `overloadKey`. */
interface PerOverload {
  readonly overloads: Readonly<Record<string, Binding>>;
}
const per = (overloads: Record<string, Binding>): PerOverload => ({ overloads });

const refuse = (reason: string): Binding => ({ refused: reason, construct: "function" });

/** The key of an overload in a per-overload binding map. */
export function overloadKey(overload: Overload): string {
  return overload.args.join(",") + (overload.variadic === true ? "…" : "");
}

const NUMERIC: readonly SqlType[] = ["int2", "int4", "int8", "float4", "float8", "numeric"];
const each = (
  types: readonly SqlType[],
  arity: number,
  binding: Binding,
): Record<string, Binding> =>
  Object.fromEntries(types.map((type) => [Array<SqlType>(arity).fill(type).join(","), binding]));

const ARITH: Binding = { kernel: "arith" };
/** float48pl and float84pl (ir/functions.ts `crossFloat`): the float kernel reads a real operand as
 * its exact double and answers in double precision. */
const CROSS_FLOAT = { "float4,float8": ARITH, "float8,float4": ARITH };
const TIME: Binding = { kernel: "timeArith" };
const INTERVAL: Binding = { kernel: "intervalArith" };

/** Kinds `compare`, `distinctFrom` and `inList` take. */
export const COMPARABLE_KINDS: ReadonlySet<PhysicalKind> = new Set<PhysicalKind>([
  "bool",
  "int32",
  "int64",
  "float64",
  "float32",
  "decimal",
  "date",
  "time",
  "timestamp",
  "text",
  "bytes",
  "uuid",
  "enum",
  "json",
  "array",
]);

/** Kinds CASE and COALESCE can produce. */
const CASE_RESULT_KINDS: ReadonlySet<PhysicalKind> = new Set<PhysicalKind>([
  ...COMPARABLE_KINDS,
  "interval",
]);

/** Kinds GREATEST and LEAST can order, and NULLIF can compare. */
const EXTREMUM_KINDS: ReadonlySet<PhysicalKind> = new Set<PhysicalKind>([
  ...COMPARABLE_KINDS,
  "interval",
]);

const bindAll = (names: string, binding: Binding): Record<string, Binding> =>
  Object.fromEntries(names.split(" ").map((name) => [name, binding]));
const JSON_GET = per({
  "json,text": { kernel: "json" },
  "json,int4": { kernel: "json" },
  "jsonb,text": { kernel: "json" },
  "jsonb,int4": { kernel: "json" },
});
const ROUND_TRUNC = per({
  float8: { kernel: "math" },
  numeric: { kernel: "numericRound" },
  "numeric,int4": { kernel: "numericRound" },
});
const EXTRACT_OVERLOADS = per({
  "text,interval": { kernel: "intervalExtract" },
  "text,date": { kernel: "temporalExtract" },
  "text,time": { kernel: "temporalExtract" },
  "text,timestamp": { kernel: "temporalExtract" },
  "text,timestamptz": { kernel: "temporalExtract" },
});

export const FUNCTION_BINDINGS: Readonly<Record<string, Binding | PerOverload>> = {
  fts_match: { kernel: "fts" },
  ...bindAll(
    "json_record json_record_value json_object jsonb_build_object jsonb_build_array to_jsonb json_build_object json_build_array json_array to_json",
    { kernel: "json" },
  ),
  json_get: JSON_GET,
  json_get_text: JSON_GET,
  ...bindAll(
    "json_typeof jsonb_typeof json_array_length jsonb_array_length jsonb_contains jsonb_exists jsonb_exists_any jsonb_exists_all",
    { kernel: "jsonInspect" },
  ),
  ...bindAll(
    "json_extract_path json_extract_path_text jsonb_concat jsonb_delete jsonb_delete_keys jsonb_set",
    { kernel: "jsonEdit" },
  ),
  generate_series: refuse("set-returning GENERATE_SERIES requires its relational operator"),
  add: per({
    ...each(NUMERIC, 2, ARITH),
    ...CROSS_FLOAT,
    "date,int4": { kernel: "calendarAdd" },
    "int4,date": { kernel: "calendarAdd" },
    "date,interval": { kernel: "calendarAdd" },
    "timestamp,interval": { kernel: "calendarAdd" },
    "timestamptz,interval": { kernel: "calendarAdd" },
    "interval,date": { kernel: "calendarAdd" },
    "interval,timestamp": { kernel: "calendarAdd" },
    "interval,timestamptz": { kernel: "calendarAdd" },
    "time,interval": TIME,
    "interval,time": TIME,
    "interval,interval": INTERVAL,
  }),
  sub: per({
    ...each(NUMERIC, 2, ARITH),
    ...CROSS_FLOAT,
    "date,date": { kernel: "temporalSub" },
    "date,int4": { kernel: "calendarAdd" },
    "date,interval": { kernel: "calendarAdd" },
    "timestamp,timestamp": { kernel: "temporalSub" },
    "timestamptz,timestamptz": { kernel: "temporalSub" },
    "timestamp,interval": { kernel: "calendarAdd" },
    "timestamptz,interval": { kernel: "calendarAdd" },
    "time,interval": TIME,
    "time,time": TIME,
    "interval,interval": INTERVAL,
  }),
  mul: per({
    ...each(NUMERIC, 2, ARITH),
    ...CROSS_FLOAT,
    "interval,float8": INTERVAL,
    "float8,interval": INTERVAL,
  }),
  div: per({
    ...each(NUMERIC, 2, ARITH),
    ...CROSS_FLOAT,
    "interval,float8": INTERVAL,
  }),
  mod: per(each(["int2", "int4", "int8", "numeric"], 2, ARITH)),
  neg: per({ ...each(NUMERIC, 1, { kernel: "neg" }), interval: INTERVAL }),
  ...bindAll("textcat array_append array_prepend", { kernel: "concat" }),
  array_cat: { kernel: "concat", kinds: new Set(["array"]) },
  ...bindAll("cardinality array_ndims array_length array_lower array_upper array_position", {
    kernel: "arrayInspect",
  }),
  ...bindAll("array_construct array_at array_any array_all", { kernel: "array" }),
  round: ROUND_TRUNC,
  trunc: ROUND_TRUNC,
  ...bindAll(
    "abs ceil floor sign sqrt exp ln log log10 power pi cbrt int_div width_bucket degrees radians sin cos tan asin acos atan atan2 gcd lcm numeric_var_pop numeric_var_samp numeric_stddev_pop numeric_stddev_samp",
    { kernel: "math" },
  ),
  ...bindAll(
    "lower upper length octet_length substr btrim ltrim rtrim replace strpos left right starts_with concat concat_ws lpad rpad overlay md5 format reverse repeat initcap lower_c upper_c initcap_c split_part translate ascii chr to_hex like_escape quote_literal quote_ident num_nonnulls num_nulls",
    { kernel: "text" },
  ),
  ...bindAll("regex_match regexp_substr regexp_replace", { kernel: "regex" }),
  ...bindAll("json_value json_query json_exists is_json", { kernel: "sqlJson" }),
  coalesce: { kernel: "coalesce", kinds: CASE_RESULT_KINDS },
  nullif: { kernel: "nullif", kinds: EXTREMUM_KINDS },
  ...bindAll("greatest least", { kernel: "extremum", kinds: EXTREMUM_KINDS }),
  ...bindAll("keep_value keep_error raise_kept", { kernel: "keptError" }),
  date_trunc: per({
    "text,timestamp": { kernel: "dateTrunc" },
    "text,timestamptz": { kernel: "dateTrunc" },
    "text,interval": { kernel: "dateTrunc" },
  }),
  extract: EXTRACT_OVERLOADS,
  date_part: EXTRACT_OVERLOADS,
  ...bindAll("make_date make_timestamp age to_char to_date to_timestamp", { kernel: "temporalFn" }),
  ...bindAll("nextval currval", { kernel: "sequence" }),
  ...bindAll("random gen_random_uuid", { kernel: "volatile" }),
};

/**
 * Explicit casts (`explicitCastAllowed`) with no kernel yet, as "from→to" over SQL types; every
 * other allowed pair has one in cast.ts. `*` stands for any type of the table; implemented
 * output functions to unbounded TEXT are implemented; input casts retain the wildcard refusal.
 */
export const CAST_REFUSALS: ReadonlyMap<string, string> = new Map([
  ["text→bytea", "casts from text to bytea"],
  ["time→interval", "time ↔ interval casts"],
  ["interval→time", "time ↔ interval casts"],
  ["json→jsonb", "json ↔ jsonb casts"],
  ["jsonb→json", "json ↔ jsonb casts"],
]);

/** Why the cast `from → to` is refused, or null when cast.ts implements it. */
export function castRefusal(from: SqlType, to: SqlType): string | null {
  if (from === to) return null;
  if (
    (from === "text" && (to === "json" || to === "jsonb")) ||
    ((from === "json" || from === "jsonb") && to === "text")
  )
    return null;
  if (to === "text") return null;
  return CAST_REFUSALS.get(`${from}→${to}`) ?? null;
}

/** The SQL type `type` stands for in an overload slot (`T` takes any). */
function matches(slot: SqlType | "T" | "any", type: PhysicalType): boolean {
  return slot === "T" || slot === "any" || sqlTypeOf(type) === slot;
}

/**
 * The overload of `fn` the argument types select, and its binding. Throws `UnsupportedPlanError`
 * for a function or overload outside ir/functions.ts and for a refused binding.
 */
export function bindCall(
  fn: string,
  args: readonly PhysicalType[],
): Extract<Binding, { kernel: CallKernel }> {
  const overloads = FUNCTIONS[fn];
  const signature = () => `${fn}(${args.map((type) => sqlTypeOf(type) ?? type.kind).join(", ")})`;
  if (overloads === undefined)
    throw new UnsupportedPlanError(`the function ${fn}, which ir/functions.ts does not list`, {
      construct: "function",
    });
  let overload: (typeof overloads)[number] | undefined;
  for (const candidate of overloads) {
    const slots = candidate.args;
    const last = slots[slots.length - 1];
    if (candidate.variadic === true) {
      if (last === undefined || args.length < slots.length) continue;
    } else if (slots.length !== args.length) {
      continue;
    }
    let varKind: PhysicalType["kind"] | undefined;
    let ok = true;
    for (let k = 0; k < args.length; k++) {
      const arg = args[k];
      const slot = k < slots.length ? slots[k] : last;
      if (arg === undefined || slot === undefined) {
        ok = false;
        break;
      }
      if (slot === "T") {
        // Every "T" argument is one type (lowering casts them to it).
        if (varKind === undefined) varKind = arg.kind;
        else if (arg.kind !== varKind) {
          ok = false;
          break;
        }
      } else if (!matches(slot, arg)) {
        ok = false;
        break;
      }
    }
    if (ok) {
      overload = candidate;
      break;
    }
  }
  if (overload === undefined)
    throw new UnsupportedPlanError(`${signature()}: no such overload in ir/functions.ts`, {
      construct: "function",
    });
  const entry = FUNCTION_BINDINGS[fn];
  const binding =
    entry === undefined
      ? undefined
      : "overloads" in entry
        ? entry.overloads[overloadKey(overload)]
        : entry;
  if (binding === undefined)
    throw new UnsupportedPlanError(`${signature()}: no kernel binding`, { construct: "function" });
  if ("refused" in binding)
    throw new UnsupportedPlanError(`${signature()}: ${binding.refused}`, {
      construct: binding.construct,
    });
  if (binding.kinds !== undefined) {
    const slots = overload.args;
    const last = slots[slots.length - 1];
    for (let k = 0; k < args.length; k++) {
      if ((k < slots.length ? slots[k] : last) === "T") {
        const variable = args[k];
        if (variable !== undefined && !binding.kinds.has(variable.kind))
          throw new UnsupportedPlanError(`${signature()} over ${variable.kind}`, {
            construct: "function",
          });
        break;
      }
    }
  }
  return binding;
}
